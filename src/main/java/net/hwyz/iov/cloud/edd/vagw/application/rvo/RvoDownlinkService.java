package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.adapter.kafka.RvoDeliveryFactProducer;
import net.hwyz.iov.cloud.edd.vagw.adapter.mqtt.VehicleMessageDownlinkPublisher;
import net.hwyz.iov.cloud.edd.vagw.application.DeliveryReason;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateStore;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.WakeAppService;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.idempotency.VehicleBridgeInbox;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.kafka.EnvelopeDlqPublisher;
import net.hwyz.iov.cloud.edd.vagw.service.BindingResolution;
import net.hwyz.iov.cloud.edd.vagw.service.BindingService;
import net.hwyz.iov.cloud.edd.vagw.service.ResolutionStatus;
import net.hwyz.iov.cloud.edd.vagw.service.SessionService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;
import vehicle.common.v1.Envelope;
import vagw.v1.Delivery;

import java.time.Instant;
import java.util.Optional;

/**
 * rvo 下行桥接服务（EDD-VAGW-DSN-CR-021 §5.2 / §18.3）。
 * <p>
 * 固定校验顺序（短路，与 FOTA 同构，差异仅在 device_id 改写与 payload_type 前缀）：
 * Inbox 幂等 → Key==Envelope.vin → service/protocol_version/payload_type → 尺寸 → 过期 →
 * VIAM 绑定 → 会话在线（离线时按唤醒登记结论区分 reason）→ device_id 填充/校验 →
 * MQTT PUBLISH QoS1 → 技术投递事实（ACCEPTED / UNKNOWN / REJECTED）。
 * </p>
 * <p>
 * 不变量：不缓存、不排队、不落盘、不重投业务指令、不自行发起唤醒；device_id 是唯一可改写字段；
 * 不在 VAGW 推进任何业务状态。
 * </p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RvoDownlinkService {

    static final long UNKNOWN_TECHNICAL_CODE = 804023L;

    private final VagwRvoProperties properties;
    private final RvoEnvelopeValidator validator;
    private final BindingService bindingService;
    private final SessionService sessionService;
    private final VehicleBridgeInbox bridgeInbox;
    private final VehicleMessageDownlinkPublisher downlinkPublisher;
    private final RvoDeliveryFactProducer deliveryFactProducer;
    private final EnvelopeDlqPublisher dlqPublisher;
    private final WakeAppService wakeAppService;
    private final RvoMetrics metrics;

    /**
     * 处理一条 rvo 下行 Kafka 消息。
     *
     * @return true 表示已可靠收敛（可提交 offset）；false 表示未可靠收敛（不提交，Kafka 重投）
     */
    public boolean processDownlink(ConsumerRecord<String, byte[]> record) {
        String kafkaKeyVin = record.key();
        byte[] value = record.value();

        Envelope.VehicleMessageEnvelope envelope;
        try {
            envelope = Envelope.VehicleMessageEnvelope.parseFrom(value);
        } catch (Exception e) {
            metrics.downlinkRejected("envelope_parse_failed");
            return moveToDlq(record, kafkaKeyVin, value, "contract_invalid: envelope parse failed");
        }

        // 1. 幂等优先（§4.8 固定校验顺序第 1 步）：message_id + 原始 bytes SHA-256。
        // 必须先于协议/TTL 校验：否则“已处理过、offset 未提交”的历史消息重投时会被
        // 重新判过期/非法并再次产出技术事实，破坏 exactly-once 的技术结论。
        String digest = VehicleBridgeInbox.digestOf(value);
        Optional<VehicleBridgeInbox.InboxRecord> existing =
                bridgeInbox.findFinal(VehicleBridgeInbox.Direction.RVO_DOWNLINK, envelope.getMessageId());
        if (existing.isPresent()) {
            if (digest.equals(existing.get().getEnvelopeSha256())) {
                log.info("rvo downlink duplicate skipped: messageId={}, state={}",
                        envelope.getMessageId(), existing.get().getState());
                return true;
            }
            metrics.downlinkRejected("digest_conflict");
            log.error("rvo downlink digest conflict: messageId={}", envelope.getMessageId());
            return moveToDlq(record, kafkaKeyVin, value, "digest_conflict");
        }

        // message_kind 仅观测（下行约定 REQUEST），不参与拒收（T021-15）
        metrics.kindObserved("downlink", validator.observeMessageKind(envelope, Envelope.MessageKind.MESSAGE_KIND_REQUEST));

        // 2~5：service / protocol_version / payload_type / 尺寸 / 过期 / Key==vin
        RvoEnvelopeValidator.Failure vf = validator.validateDownlink(envelope, value, kafkaKeyVin);
        if (vf != null) {
            switch (vf.reason()) {
                case CONTRACT_INVALID, PAYLOAD_TYPE_DENIED, SIZE_EXCEEDED -> {
                    metrics.downlinkRejected(vf.reason().name());
                    log.warn("rvo downlink contract invalid: {}", vf.message());
                    // 先确认 DLQ 已写成功，才落幂等记录；否则重投会因命中幂等而丢失 DLQ
                    boolean dlqOk = moveToDlq(record, kafkaKeyVin, value,
                            "contract_invalid: " + vf.message());
                    if (dlqOk) {
                        recordDlqInbox(record, envelope, digest, vf.reason().name());
                    }
                    return dlqOk;
                }
                case DEVICE_MISMATCH -> {
                    return rejectWithFact(record, envelope, kafkaKeyVin,
                            DeliveryReason.DEVICE_MISMATCH, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED);
                }
                case OPERATION_EXPIRED -> {
                    // 零 MQTT 调用（T021-05）
                    return rejectWithFact(record, envelope, kafkaKeyVin,
                            DeliveryReason.OPERATION_EXPIRED, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED);
                }
            }
        }

        // 6. VIN → hsmUid 绑定（复用 CR-007/CR-019/CR-020）
        BindingResolution bindingRes = bindingService.resolveByVin(kafkaKeyVin);
        if (bindingRes.status() != ResolutionStatus.RESOLVED) {
            DeliveryReason reason = switch (bindingRes.status()) {
                case BINDING_CONFLICT -> DeliveryReason.BINDING_CONFLICT;
                case DEPENDENCY_UNAVAILABLE -> DeliveryReason.BINDING_DEPENDENCY_UNAVAILABLE;
                case CONTEXT_MISSING -> DeliveryReason.BINDING_CONTEXT_MISSING;
                default -> DeliveryReason.VIN_UNBOUND;
            };
            return rejectWithFact(record, envelope, kafkaKeyVin, reason, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED);
        }
        String hsmUid = bindingRes.binding().getHsmUid();

        // 7. 会话在线？否 → 唤醒登记结论（stage=WAKE_GATE）: VEHICLE_OFFLINE(804007)
        if (!sessionService.isOnlineByDeviceSn(hsmUid)) {
            OfflineReason offline = resolveOfflineReason(kafkaKeyVin);
            return rejectWithFact(record, envelope, kafkaKeyVin, offline.reason(), offline.stage());
        }

        // 8. device_id 唯一可改写字段：空 → 填充 hsmUid；非空且不一致 → DEVICE_MISMATCH
        RvoDeviceIdRewriter.Result rewrite;
        try {
            rewrite = RvoDeviceIdRewriter.rewrite(envelope, value, hsmUid);
        } catch (RuntimeException e) {
            log.error("rvo downlink device_id rewrite failed: vin={}, messageId={}",
                    LogMask.mask(kafkaKeyVin), envelope.getMessageId(), e);
            return rejectWithFact(record, envelope, kafkaKeyVin,
                    DeliveryReason.DEVICE_MISMATCH, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED);
        }
        if (rewrite.outcome() == RvoDeviceIdRewriter.Outcome.MISMATCH) {
            return rejectWithFact(record, envelope, kafkaKeyVin,
                    DeliveryReason.DEVICE_MISMATCH, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED);
        }
        byte[] publishBytes = rewrite.bytes();
        if (publishBytes.length > properties.getMaxEnvelopeBytes()) {
            metrics.downlinkRejected("SIZE_EXCEEDED_AFTER_REWRITE");
            return moveToDlq(record, kafkaKeyVin, publishBytes, "size_exceeded_after_device_id_rewrite");
        }

        // 9. PUBLISH vehicle/{hsmUid}/down/rvo QoS1
        String mqttTopic = properties.mqttDownTemplate().replace("{device-key}", hsmUid);
        try {
            downlinkPublisher.publish(mqttTopic, publishBytes);
        } catch (org.eclipse.paho.client.mqttv3.MqttException e) {
            // 发布确定失败（未连上/客户端异常）→ MQTT_PUBLISH_FAILED（804012）
            log.error("rvo downlink MQTT publish failed: vin={}, messageId={}",
                    LogMask.mask(kafkaKeyVin), envelope.getMessageId(), e);
            return rejectWithFact(record, envelope, kafkaKeyVin,
                    DeliveryReason.MQTT_PUBLISH_FAILED, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED);
        } catch (Exception e) {
            // 已发出但无 PUBACK / 中断 → 结果未知（reason 省略，804023），不重投业务指令（T021-07）
            log.error("rvo downlink publish outcome unknown: vin={}, messageId={}",
                    LogMask.mask(kafkaKeyVin), envelope.getMessageId(), e);
            return recordUnknown(record, envelope, kafkaKeyVin);
        }

        // 10. 技术 ACCEPTED（仅技术接管，不等于车端收到/执行成功）
        try {
            deliveryFactProducer.produce(RvoDeliveryFactFactory.accepted(
                            envelope.getMessageId(),
                            envelope.hasCorrelationId() ? envelope.getCorrelationId() : envelope.getRequestId(),
                            kafkaKeyVin, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED,
                            System.currentTimeMillis()),
                    kafkaKeyVin);
        } catch (Exception e) {
            log.error("rvo downlink ACCEPTED fact produce failed: vin={}, messageId={}",
                    LogMask.mask(kafkaKeyVin), envelope.getMessageId(), e);
            return false;
        }
        recordInbox(record, envelope, digest, mqttTopic, VehicleBridgeInbox.State.ACCEPTED,
                "OUTCOME_ACCEPTED", null, null);
        metrics.deliveryFact(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED,
                Delivery.Outcome.OUTCOME_ACCEPTED.name(), null);
        log.info("rvo downlink delivered (technical): vin={}, deviceId={}, messageId={}, topic={}",
                LogMask.mask(kafkaKeyVin), LogMask.mask(hsmUid), envelope.getMessageId(),
                LogMask.maskIn(mqttTopic, hsmUid));
        return true;
    }

    /**
     * 离线拒绝原因选择（D-021-07，确定性触发路径）：
     * 有 CHANNEL_NOT_CONFIGURED 登记 → WAKE_NOT_SUPPORTED(stage=WAKE_GATE)；
     * 有其它拒绝登记 → WAKE_REJECTED(stage=WAKE_GATE)；无登记或依赖不可用 → VEHICLE_OFFLINE(804007)。
     * <p>
     * EDD-VAGW-DSN-CR-022 §4.5：{@code extended-stages-enabled=false}（默认）时不得产出
     * {@code WAKE_GATE}，回落到旧语义 {@code DOWNLINK_RECEIVED + VEHICLE_OFFLINE}；不得改写 stage
     * 或写空串。
     * </p>
     */
    private OfflineReason resolveOfflineReason(String vin) {
        Optional<RvoWakeStateStore.PendingWake> pending = wakeAppService.findPending(vin);
        if (!properties.getDelivery().isExtendedStagesEnabled()) {
            if (pending.isPresent()) {
                metrics.deliveryFactSuppressed(RvoDeliveryFacts.STAGE_WAKE_GATE);
                log.info("rvo WAKE_GATE fact suppressed (extended stages disabled): vin={}", LogMask.mask(vin));
            }
            return new OfflineReason(DeliveryReason.VEHICLE_OFFLINE, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED);
        }
        if (pending.isPresent()) {
            RvoWakeStateStore.PendingWake wake = pending.get();
            if (!wake.accepted()) {
                if (wake.rejectReason() == null || wake.rejectReason().isBlank()) {
                    return new OfflineReason(DeliveryReason.WAKE_REJECTED, RvoDeliveryFacts.STAGE_WAKE_GATE);
                }
                if ("CHANNEL_NOT_CONFIGURED".equals(wake.rejectReason())) {
                    return new OfflineReason(DeliveryReason.WAKE_NOT_SUPPORTED, RvoDeliveryFacts.STAGE_WAKE_GATE);
                }
                return new OfflineReason(DeliveryReason.WAKE_REJECTED, RvoDeliveryFacts.STAGE_WAKE_GATE);
            }
        }
        return new OfflineReason(DeliveryReason.VEHICLE_OFFLINE, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED);
    }

    private record OfflineReason(DeliveryReason reason, String stage) {
    }

    /**
     * 不可投递：生产技术投递事实（REJECTED + reason）并记录 Inbox。
     * 生产失败则不提交 offset，交由 Kafka 重投（Inbox 幂等避免重复下发）。
     */
    private boolean rejectWithFact(ConsumerRecord<String, byte[]> record,
                                   Envelope.VehicleMessageEnvelope envelope,
                                   String vin, DeliveryReason reason, String stage) {
        try {
            deliveryFactProducer.produce(RvoDeliveryFactFactory.rejected(
                    envelope.getMessageId(),
                    envelope.hasCorrelationId() ? envelope.getCorrelationId() : envelope.getRequestId(),
                    vin, stage, reason, System.currentTimeMillis()), vin);
        } catch (Exception e) {
            log.error("rvo downlink {} fact produce failed: vin={}, messageId={}",
                    reason, LogMask.mask(vin), envelope.getMessageId(), e);
            return false;
        }
        recordInbox(record, envelope, VehicleBridgeInbox.digestOf(record.value()), null,
                VehicleBridgeInbox.State.REJECTED, "OUTCOME_REJECTED", reason.name(), null);
        metrics.downlinkRejected(reason.name());
        metrics.deliveryFact(stage, Delivery.Outcome.OUTCOME_REJECTED.name(), reason.name());
        log.info("rvo downlink rejected (technical): vin={}, messageId={}, reason={}, stage={}",
                LogMask.mask(vin), envelope.getMessageId(), reason, stage);
        return true;
    }

    /** 结果未知：OUTCOME_UNKNOWN（reason 省略，804023 内部），不得产出 804007 */
    private boolean recordUnknown(ConsumerRecord<String, byte[]> record,
                                  Envelope.VehicleMessageEnvelope envelope, String vin) {
        try {
            deliveryFactProducer.produce(RvoDeliveryFactFactory.unknown(
                    envelope.getMessageId(),
                    envelope.hasCorrelationId() ? envelope.getCorrelationId() : envelope.getRequestId(),
                    vin, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, System.currentTimeMillis()), vin);
        } catch (Exception e) {
            log.error("rvo downlink UNKNOWN fact produce failed: vin={}, messageId={}",
                    LogMask.mask(vin), envelope.getMessageId(), e);
            return false;
        }
        recordInbox(record, envelope, VehicleBridgeInbox.digestOf(record.value()), null,
                VehicleBridgeInbox.State.REJECTED, "OUTCOME_UNKNOWN", null, null);
        metrics.deliveryFact(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED,
                Delivery.Outcome.OUTCOME_UNKNOWN.name(), null);
        log.warn("rvo downlink outcome unknown (code {}): vin={}, messageId={}",
                UNKNOWN_TECHNICAL_CODE, LogMask.mask(vin), envelope.getMessageId());
        return true;
    }

    private void recordInbox(ConsumerRecord<String, byte[]> record,
                             Envelope.VehicleMessageEnvelope envelope, String digest,
                             String mqttRoute, VehicleBridgeInbox.State state,
                             String outcome, String reason, String resultMessageId) {
        try {
            bridgeInbox.recordFinal(VehicleBridgeInbox.InboxRecord.builder()
                    .direction(VehicleBridgeInbox.Direction.RVO_DOWNLINK.name())
                    .messageId(envelope.getMessageId())
                    .envelopeSha256(digest)
                    .kafkaTopic(record.topic())
                    .partition(record.partition())
                    .offset(record.offset())
                    .mqttRoute(mqttRoute)
                    .state(state.name())
                    .outcome(outcome)
                    .reason(reason)
                    .resultMessageId(resultMessageId)
                    .updatedAt(Instant.now())
                    .build());
        } catch (Exception e) {
            log.warn("rvo downlink inbox record failed: messageId={}, err={}",
                    envelope.getMessageId(), e.getMessage());
        }
    }

    /**
     * 契约非法类消息的幂等落盘（DLQED）：message_id 为空无法构成幂等键，跳过（不伪造键）。
     * 写入失败仅告警，不影响 DLQ 主流程。
     */
    private void recordDlqInbox(ConsumerRecord<String, byte[]> record,
                                Envelope.VehicleMessageEnvelope envelope,
                                String digest, String reason) {
        if (envelope.getMessageId() == null || envelope.getMessageId().isBlank()) {
            return;
        }
        recordInbox(record, envelope, digest, null, VehicleBridgeInbox.State.DLQED,
                "OUTCOME_UNKNOWN", reason, null);
    }

    private boolean moveToDlq(ConsumerRecord<String, byte[]> record, String key, byte[] value, String reason) {
        try {
            dlqPublisher.publish(properties.getDownlinkDlqTopic(), key, value, reason);
            return true;
        } catch (Exception e) {
            log.error("rvo downlink DLQ publish failed: key={}, reason={}", LogMask.mask(key), reason, e);
            return false;
        }
    }
}
