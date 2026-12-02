package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.ProtocolContractGuard;
import org.springframework.stereotype.Component;
import vehicle.common.v1.Envelope;

import java.util.Set;

/**
 * rvo Envelope 元数据校验器（EDD-VAGW-DSN-CR-021 §18.3 RVO profile）。
 * <p>
 * 与 FOTA profile 隔离实现：FOTA 校验器（{@code VehicleEnvelopeValidator}）行为与字节身份零回归，
 * 本类只承载 rvo 差异（service / protocol_version / payload_type 前缀 allowlist / 尺寸）。
 * </p>
 * <p>
 * 不变量：
 * <ul>
 *   <li>{@code message_kind} SHALL NOT 参与拒收：EVENT / REQUEST / RESPONSE / UNSPECIFIED 任何取值
 *       均不拦截，只统计并告警（T021-15）；</li>
 *   <li>payload_type 方向必须与 PAR-PROTO 登记一致（{@link RvoPayloadTypes}）：
 *       {@code RemoteOperationRequest} 仅下行，其余四类仅上行；方向不符 = 契约违背 → DLQ，
 *       但未登记的新类型不因「方向未知」提前拒绝（前向兼容）；</li>
 *   <li>804003 仅来自 service / protocol_version / payload_type 非法与既有 device_id 身份不一致；</li>
 *   <li>不解析 payload（仅做尺寸与存在性检查）。</li>
 * </ul>
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RvoEnvelopeValidator {

    private final VagwRvoProperties properties;
    private final ProtocolContractGuard contractGuard;

    /**
     * rvo 公共校验（上下行共用）：尺寸、必填字段、service、protocol_version、payload_type 前缀、
     * payload 尺寸、expire_at_ms。
     *
     * @return {@code null} 表示通过
     */
    public Failure validateCommon(Envelope.VehicleMessageEnvelope envelope, byte[] envelopeBytes) {
        if (envelope == null) {
            return new Failure(Reason.CONTRACT_INVALID, "envelope is null");
        }
        if (envelopeBytes != null && envelopeBytes.length > properties.getMaxEnvelopeBytes()) {
            return new Failure(Reason.SIZE_EXCEEDED,
                    "envelope exceeds max size: " + envelopeBytes.length);
        }
        if (isBlank(envelope.getMessageId())) {
            return new Failure(Reason.CONTRACT_INVALID, "missing message_id");
        }
        if (isBlank(envelope.getProtocolVersion())) {
            return new Failure(Reason.CONTRACT_INVALID, "missing protocol_version");
        }
        if (isBlank(envelope.getPayloadType())) {
            return new Failure(Reason.CONTRACT_INVALID, "missing payload_type");
        }
        if (!properties.getService().equals(envelope.getService())) {
            return new Failure(Reason.CONTRACT_INVALID, "service mismatch: " + envelope.getService());
        }
        if (!properties.getProtocolVersion().equals(envelope.getProtocolVersion())) {
            return new Failure(Reason.CONTRACT_INVALID,
                    "protocol_version mismatch: " + envelope.getProtocolVersion());
        }
        // payload_type 前缀 allowlist（PAR-PROTO registry 尚未登记 rvo 类型时的唯一硬门禁，
        // 见 EDD-VAGW-DSN-CR-021 §18.3 步骤 6 与 V-021-03）
        if (!envelope.getPayloadType().startsWith(properties.payloadTypePrefix())) {
            return new Failure(Reason.PAYLOAD_TYPE_DENIED,
                    "payload_type outside rvo prefix allowlist: " + maskType(envelope.getPayloadType()));
        }
        if (hasRegisteredRvoTypes() && !contractGuard.payloadTypes().contains(envelope.getPayloadType())) {
            return new Failure(Reason.PAYLOAD_TYPE_DENIED,
                    "payload_type not in PAR-PROTO registry: " + maskType(envelope.getPayloadType()));
        }
        if (envelope.getPayload() == null || envelope.getPayload().isEmpty()) {
            return new Failure(Reason.CONTRACT_INVALID, "missing payload");
        }
        if (envelope.getPayload().size() > properties.getMaxPayloadBytes()) {
            return new Failure(Reason.SIZE_EXCEEDED, "payload exceeds max size: " + envelope.getPayload().size());
        }
        if (envelope.hasExpireAtMs() && envelope.getExpireAtMs() > 0
                && envelope.getExpireAtMs() <= System.currentTimeMillis()) {
            return new Failure(Reason.OPERATION_EXPIRED, "message expired (expire_at_ms)");
        }
        return null;
    }

    /**
     * rvo 上行校验：公共校验 + device_id 必填（身份一致性由 {@link #validateUplinkIdentity} 单独校验）+ vin 必填。
     * <p>上行永不改写 bytes（含 device_id），VIN 只作解析输入，不补写。</p>
     */
    public Failure validateUplink(Envelope.VehicleMessageEnvelope envelope, byte[] envelopeBytes) {
        Failure common = validateCommon(envelope, envelopeBytes);
        if (common != null) {
            return common;
        }
        if (isBlank(envelope.getDeviceId())) {
            return new Failure(Reason.CONTRACT_INVALID, "uplink missing device_id");
        }
        if (isBlank(envelope.getVin())) {
            return new Failure(Reason.CONTRACT_INVALID, "uplink missing vin in envelope");
        }
        return validateDirection(envelope.getPayloadType(), RvoPayloadTypes.Direction.UPLINK);
    }

    /**
     * 上行身份一致性（U-021-09）：Topic device key ＝ 接入身份 ＝ Envelope.device_id（只复核，不改写）。
     */
    public Failure validateUplinkIdentity(String topicDeviceKey, String envelopeDeviceId) {
        if (isBlank(topicDeviceKey) || isBlank(envelopeDeviceId)
                || !topicDeviceKey.equals(envelopeDeviceId)) {
            return new Failure(Reason.DEVICE_MISMATCH, "topic device key / access identity / device_id mismatch");
        }
        return null;
    }

    /**
     * rvo 下行校验：公共校验 + Kafka Key(VIN) 与 Envelope.vin 一致性。
     * <p>device_id 允许为空（下行唯一可改写字段，由 {@link RvoDeviceIdRewriter} 填充）。</p>
     */
    public Failure validateDownlink(Envelope.VehicleMessageEnvelope envelope, byte[] envelopeBytes,
                                    String kafkaKeyVin) {
        Failure common = validateCommon(envelope, envelopeBytes);
        if (common != null) {
            return common;
        }
        if (isBlank(envelope.getVin())) {
            return new Failure(Reason.CONTRACT_INVALID, "downlink missing vin in envelope");
        }
        if (isBlank(kafkaKeyVin)) {
            return new Failure(Reason.CONTRACT_INVALID, "downlink kafka key (vin) is blank");
        }
        if (!envelope.getVin().trim().equalsIgnoreCase(kafkaKeyVin.trim())) {
            return new Failure(Reason.DEVICE_MISMATCH, "envelope vin does not match kafka key vin");
        }
        return validateDirection(envelope.getPayloadType(), RvoPayloadTypes.Direction.DOWNLINK);
    }

    /**
     * payload_type 方向校验（PAR-PROTO-DSN-CR-012）：下行只允许 Request，上行只允许其余四类。
     * <p>未登记类型方向未知 → 返回 null，由 prefix / registry 门禁裁定（不提前拒绝）。</p>
     */
    private static Failure validateDirection(String payloadType, RvoPayloadTypes.Direction expected) {
        java.util.Optional<RvoPayloadTypes.Direction> actual = RvoPayloadTypes.directionOf(payloadType);
        if (actual.isEmpty() || actual.get() == expected) {
            return null;
        }
        return new Failure(Reason.PAYLOAD_TYPE_DENIED,
                "payload_type direction mismatch: expected=" + expected + " actual=" + actual.get()
                        + " type=" + maskType(payloadType));
    }

    /**
     * message_kind 观测（SHALL NOT 拒收）：只产生指标与日志，不参与准入。
     *
     * @param expected 约定值（上行 EVENT / 下行 REQUEST）
     * @return true 表示与约定不一致（仅观测）
     */
    public boolean observeMessageKind(Envelope.VehicleMessageEnvelope envelope, Envelope.MessageKind expected) {
        return envelope.getMessageKind() != expected;
    }

    /**
     * PAR-PROTO registry 是否已登记 rvo payload_type（V-021-03 登记进度自动生效，无需改代码）。
     */
    private boolean hasRegisteredRvoTypes() {
        Set<String> registry = contractGuard.payloadTypes();
        if (registry == null || registry.isEmpty()) {
            return false;
        }
        String prefix = properties.payloadTypePrefix();
        return registry.stream().anyMatch(t -> t != null && t.startsWith(prefix));
    }

    private static String maskType(String payloadType) {
        return net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask.maskPayloadType(payloadType);
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    /** 校验失败原因（受控、有界） */
    public enum Reason {
        /** 不可恢复契约错误 → DLQ */
        CONTRACT_INVALID,
        /** payload_type 越界 / 不在 PAR-PROTO registry → DLQ */
        PAYLOAD_TYPE_DENIED,
        /** 超过 Envelope/payload 上限 → DLQ */
        SIZE_EXCEEDED,
        /** 身份不一致（Kafka Key/vin、device_id）→ 技术投递 REJECTED */
        DEVICE_MISMATCH,
        /** Envelope 过期 → OPERATION_EXPIRED / 804011 */
        OPERATION_EXPIRED
    }

    public record Failure(Reason reason, String message) {
    }
}
