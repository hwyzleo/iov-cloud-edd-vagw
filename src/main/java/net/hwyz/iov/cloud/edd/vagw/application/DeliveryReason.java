package net.hwyz.iov.cloud.edd.vagw.application;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import vagw.v1.Delivery;

/**
 * VAGW 技术投递原因（EDD-VAGW-DSN-CR-006 §8 + EDD-VAGW-DSN-CR-021 §4.4）。
 * <p>
 * 仅表达 VAGW／MQTT／唤醒通道的技术接管层面拒绝原因；不宣称业务成功或失败，
 * 不承载车端业务码（payload.reasonCode 由上游原样透传，不映射为本枚举）。
 * 与 proto-vagw 的 OUTCOME 枚举配合：REJECTED + retryable 语义。
 * </p>
 * <p>
 * 结果未知（OUTCOME_UNKNOWN）不引入新枚举：由 Outcome 表达、reason 省略（804023 内部）。
 * </p>
 */
@Getter
@RequiredArgsConstructor
public enum DeliveryReason {
    VEHICLE_OFFLINE(Delivery.Outcome.OUTCOME_REJECTED, true, 300_000L),
    VIN_UNBOUND(Delivery.Outcome.OUTCOME_REJECTED, true, 300_000L),
    BINDING_CONFLICT(Delivery.Outcome.OUTCOME_REJECTED, false, null),
    BINDING_DEPENDENCY_UNAVAILABLE(Delivery.Outcome.OUTCOME_REJECTED, true, 30_000L),
    BINDING_CONTEXT_MISSING(Delivery.Outcome.OUTCOME_REJECTED, true, 30_000L),
    DEVICE_MISMATCH(Delivery.Outcome.OUTCOME_REJECTED, false, null),
    PERMISSION_DENIED(Delivery.Outcome.OUTCOME_REJECTED, false, null),
    MESSAGE_EXPIRED(Delivery.Outcome.OUTCOME_REJECTED, false, null),
    MQTT_PUBLISH_FAILED(Delivery.Outcome.OUTCOME_REJECTED, true, 300_000L),
    // --- EDD-VAGW-DSN-CR-021 §4.4 新增 4 项（技术事实，冻结词表） ---
    /** 唤醒通道未配置（adapter=NONE），确认未下发 → 804018 */
    WAKE_NOT_SUPPORTED(Delivery.Outcome.OUTCOME_REJECTED, false, null),
    /** 唤醒通道确定性拒绝，确认未下发 → 804019 */
    WAKE_REJECTED(Delivery.Outcome.OUTCOME_REJECTED, false, null),
    /** 唤醒后会话未在观测窗口恢复，确认未下发 → 804022 */
    SESSION_RECOVERY_TIMEOUT(Delivery.Outcome.OUTCOME_REJECTED, true, 30_000L),
    /** 下行 Envelope 过期（rvo 口径，复用 804011） */
    OPERATION_EXPIRED(Delivery.Outcome.OUTCOME_REJECTED, false, null);

    private final Delivery.Outcome outcome;
    private final boolean retryable;
    private final Long retryAfterMs;
}
