package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.idempotency.VehicleBridgeInbox;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.kafka.EnvelopeDlqPublisher;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.kafka.EnvelopeKafkaProducer;
import net.hwyz.iov.cloud.edd.vagw.model.enums.ErrorCode;
import net.hwyz.iov.cloud.edd.vagw.service.BindingResolution;
import net.hwyz.iov.cloud.edd.vagw.service.BindingService;
import net.hwyz.iov.cloud.edd.vagw.service.ResolutionStatus;
import org.springframework.stereotype.Service;
import vehicle.common.v1.Envelope;

import java.time.Instant;
import java.util.Optional;

/**
 * rvo 上行桥接服务（EDD-VAGW-DSN-CR-021 §5.1 / §18.3）。
 * <p>
 * 不变量：
 * <ul>
 *   <li>不解析业务 payload（仅 payload_type 前缀 allowlist、TTL、尺寸）；上行 bytes 永不改写；</li>
 *   <li>不按 payload 类型建 Topic、不拆流、不合并/重排、不生成业务结果（单流 vagw.rvo.uplink）；</li>
 *   <li>{@code message_kind} 不参与拒收（EVENT/REQUEST/RESPONSE/UNSPECIFIED 均放行，仅观测）；</li>
 *   <li>{@code payload.reasonCode} 原样透传在上行 Envelope bytes 中，不映射为 DeliveryReason；</li>
 *   <li>device_id 上行只复核不改写（TBOX §26.15.2 未决项，U-021-06）；</li>
 *   <li>本期 Envelope 不含 signature/nonce：VAGW 不校验、不剥离、不重排，含 unknown fields 逐字节保真。</li>
 * </ul>
 * </p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RvoUplinkService {

    private final VagwRvoProperties properties;
    private final RvoEnvelopeValidator validator;
    private final BindingService bindingService;
    private final VehicleBridgeInbox bridgeInbox;
    private final EnvelopeKafkaProducer kafkaProducer;
    private final EnvelopeDlqPublisher dlqPublisher;
    private final RvoMetrics metrics;

    /**
     * 处理 rvo 上行。
     *
     * @param envelopeBytes  原始 Envelope bytes（value 事实来源，永不改写）
     * @param topicDeviceKey MQTT Topic device key（EMQX ACL 已约束为接入身份）
     */
    public UplinkResult processUpload(byte[] envelopeBytes, String topicDeviceKey) {
        Envelope.VehicleMessageEnvelope envelope;
        try {
            envelope = Envelope.VehicleMessageEnvelope.parseFrom(envelopeBytes);
        } catch (Exception e) {
            metrics.uplinkRejected("envelope_parse_failed");
            dlqBestEffort(topicDeviceKey, envelopeBytes, "contract_invalid: envelope parse failed");
            return UplinkResult.fail(ErrorCode.INVALID_ENVELOPE, "envelope_parse_failed");
        }

        // message_kind 仅观测（上行约定 EVENT），不参与拒收
        metrics.kindObserved("uplink", validator.observeMessageKind(envelope, Envelope.MessageKind.MESSAGE_KIND_EVENT));

        RvoEnvelopeValidator.Failure vf = validator.validateUplink(envelope, envelopeBytes);
        if (vf != null) {
            metrics.uplinkRejected(vf.reason().name());
            dlqBestEffort(topicDeviceKey, envelopeBytes, "contract_invalid: " + vf.reason() + ": " + vf.message());
            recordInbox(envelope, envelopeBytes, VehicleBridgeInbox.State.DLQED, vf.reason().name(), null, null);
            return UplinkResult.fail(ErrorCode.INVALID_ENVELOPE, vf.reason().name());
        }

        // 身份一致性：Topic device key ＝ 接入身份 ＝ Envelope.device_id（只复核，不改写）
        RvoEnvelopeValidator.Failure ai = validator.validateUplinkIdentity(topicDeviceKey, envelope.getDeviceId());
        if (ai != null) {
            metrics.uplinkRejected("identity_mismatch");
            dlqBestEffort(topicDeviceKey, envelopeBytes, "identity_mismatch");
            recordInbox(envelope, envelopeBytes, VehicleBridgeInbox.State.DLQED, "IDENTITY_MISMATCH", null, null);
            return UplinkResult.fail(ErrorCode.IDENTITY_MISMATCH, "identity_mismatch");
        }

        // 绑定解析（复用 CR-020 三级自愈；Envelope.vin 只作解析输入，不补写）
        BindingResolution bindingRes = bindingService.resolveForUplink(envelope.getDeviceId(), envelope.getVin());
        if (bindingRes.status() != ResolutionStatus.RESOLVED) {
            String dlqReason = switch (bindingRes.status()) {
                case CONTEXT_MISSING -> "binding_context_missing";
                case DEPENDENCY_UNAVAILABLE -> "binding_dependency_unavailable";
                case BINDING_CONFLICT -> "binding_conflict";
                default -> "vin_unbound";
            };
            ErrorCode ec = switch (bindingRes.status()) {
                case CONTEXT_MISSING -> ErrorCode.BINDING_CONTEXT_MISSING;
                case DEPENDENCY_UNAVAILABLE -> ErrorCode.BINDING_DEPENDENCY_UNAVAILABLE;
                case BINDING_CONFLICT -> ErrorCode.BINDING_CONFLICT;
                default -> ErrorCode.VIN_UNAUTHORIZED;
            };
            metrics.uplinkRejected(dlqReason);
            dlqBestEffort(topicDeviceKey, envelopeBytes, dlqReason);
            recordInbox(envelope, envelopeBytes, VehicleBridgeInbox.State.DLQED, dlqReason.toUpperCase(), null, null);
            return UplinkResult.fail(ec, dlqReason);
        }
        String vin = bindingRes.binding().getVin();
        if (!envelope.getVin().equalsIgnoreCase(vin)) {
            metrics.uplinkRejected("vin_mismatch_binding");
            log.warn("rvo uplink rejected: envelope vin mismatch binding, deviceId={}, messageId={}",
                    LogMask.mask(envelope.getDeviceId()), envelope.getMessageId());
            dlqBestEffort(topicDeviceKey, envelopeBytes, "vin_mismatch_binding");
            recordInbox(envelope, envelopeBytes, VehicleBridgeInbox.State.DLQED, "DEVICE_MISMATCH", null, null);
            return UplinkResult.fail(ErrorCode.IDENTITY_MISMATCH, "vin_mismatch_binding");
        }

        // 幂等：message_id + 原始 bytes SHA-256
        String digest = VehicleBridgeInbox.digestOf(envelopeBytes);
        Optional<VehicleBridgeInbox.InboxRecord> existing =
                bridgeInbox.findFinal(VehicleBridgeInbox.Direction.RVO_UPLINK, envelope.getMessageId());
        if (existing.isPresent()) {
            if (digest.equals(existing.get().getEnvelopeSha256())) {
                log.info("rvo uplink duplicate skipped: messageId={}", envelope.getMessageId());
                return UplinkResult.success();
            }
            metrics.uplinkRejected("digest_conflict");
            dlqBestEffort(vin, envelopeBytes, "digest_conflict");
            return UplinkResult.fail(ErrorCode.INVALID_ENVELOPE, "digest_conflict");
        }

        EnvelopeKafkaProducer.SendResult result = produceWithRetry(envelopeBytes, envelope, vin);
        if (result == null) {
            recordInbox(envelope, envelopeBytes, VehicleBridgeInbox.State.DLQED, "produce_retries_exceeded", null, null);
            dlqBestEffort(vin, envelopeBytes, "produce_retries_exceeded");
            metrics.uplinkRejected("produce_retries_exceeded");
            return UplinkResult.fail(ErrorCode.ROUTE_UNAVAILABLE, "produce_retries_exceeded");
        }

        recordInbox(envelope, envelopeBytes, VehicleBridgeInbox.State.ACCEPTED, null,
                result.partition(), result.offset());
        log.info("rvo uplink bridged: deviceId={}, vin={}, messageId={}, payloadType={}",
                LogMask.mask(envelope.getDeviceId()), LogMask.mask(vin), envelope.getMessageId(),
                LogMask.maskPayloadType(envelope.getPayloadType()));
        return UplinkResult.success();
    }

    private EnvelopeKafkaProducer.SendResult produceWithRetry(byte[] envelopeBytes,
                                                             Envelope.VehicleMessageEnvelope envelope,
                                                             String vin) {
        Exception last = null;
        int attempts = Math.max(1, properties.getUplinkProduceRetries());
        for (int i = 0; i < attempts; i++) {
            try {
                return kafkaProducer.sendUplink(properties.getUplinkTopic(), vin, envelopeBytes, envelope,
                        Instant.now().toString());
            } catch (Exception e) {
                last = e;
                log.warn("rvo uplink Kafka produce attempt {}/{} failed: messageId={}, err={}",
                        i + 1, attempts, envelope.getMessageId(), e.getMessage());
                if (i < attempts - 1 && properties.getUplinkProduceRetryDelayMs() > 0) {
                    try {
                        Thread.sleep(properties.getUplinkProduceRetryDelayMs());
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return null;
                    }
                }
            }
        }
        log.error("rvo uplink Kafka produce exhausted retries: messageId={}", envelope.getMessageId(), last);
        return null;
    }

    private void recordInbox(Envelope.VehicleMessageEnvelope envelope, byte[] envelopeBytes,
                             VehicleBridgeInbox.State state, String reason, Integer partition, Long offset) {
        try {
            bridgeInbox.recordFinal(VehicleBridgeInbox.InboxRecord.builder()
                    .direction(VehicleBridgeInbox.Direction.RVO_UPLINK.name())
                    .messageId(envelope.getMessageId())
                    .envelopeSha256(VehicleBridgeInbox.digestOf(envelopeBytes))
                    .kafkaTopic(properties.getUplinkTopic())
                    .partition(partition)
                    .offset(offset)
                    .state(state.name())
                    .outcome(state == VehicleBridgeInbox.State.ACCEPTED
                            ? "OUTCOME_ACCEPTED" : "OUTCOME_UNKNOWN")
                    .reason(reason)
                    .updatedAt(Instant.now())
                    .build());
        } catch (Exception e) {
            log.warn("rvo uplink inbox record failed: messageId={}, err={}",
                    envelope.getMessageId(), e.getMessage());
        }
    }

    private void dlqBestEffort(String key, byte[] envelopeBytes, String reason) {
        try {
            dlqPublisher.publish(properties.getUplinkDlqTopic(), key, envelopeBytes, reason);
        } catch (Exception e) {
            log.error("rvo uplink DLQ publish failed: reason={}", reason, e);
        }
    }

    /** 上行处理结果 */
    public record UplinkResult(boolean ok, ErrorCode errorCode, String reason) {

        public static UplinkResult success() {
            return new UplinkResult(true, null, null);
        }

        public static UplinkResult fail(ErrorCode code, String reason) {
            return new UplinkResult(false, code, reason);
        }
    }
}
