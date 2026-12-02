package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

/**
 * 唤醒通道对外拒绝原因（EDD-VAGW-DSN-CR-021 §19.2.2 / §16.4）。
 * <p>
 * 严格四值，不扩枚举；{@code accepted=true} 时省略。细分原因（REDIS_UNAVAILABLE /
 * GLOBAL_RATE_LIMITED / WAKE_DISABLED / SCOPE_DENIED）只进可选 {@code detail_reason}
 * 与日志/指标，TSP 与 App SHALL NOT 据此做业务判定。
 * </p>
 */
public enum WakeRejectReason {

    /** 通道未配置（本期 adapter=NONE，默认结论） */
    CHANNEL_NOT_CONFIGURED,
    /** 车辆不可唤醒（通道确定性判定） */
    DEVICE_NOT_WAKEABLE,
    /** 限频（每设备 / 全局） */
    RATE_LIMITED,
    /** 拒绝（含依赖不可用时的 fail-closed） */
    DENIED
}
