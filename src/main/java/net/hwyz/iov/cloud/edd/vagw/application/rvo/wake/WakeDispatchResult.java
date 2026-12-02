package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

/**
 * 唤醒通道派发结果（EDD-VAGW-DSN-CR-021 §5.3 SPI）。
 * <p>
 * {@code accepted=true} 仅表示「通道受理」，不等于车辆已上线 / 会话已恢复 / 指令已下发 / 操作成功；
 * {@code channelDetail} 只进 {@code detail_reason} 与日志，不参与业务判定。
 * </p>
 */
public record WakeDispatchResult(boolean accepted, WakeRejectReason rejectReason, String channelDetail) {

    public static WakeDispatchResult accepted(String channelDetail) {
        return new WakeDispatchResult(true, null, channelDetail);
    }

    public static WakeDispatchResult rejected(WakeRejectReason reason, String channelDetail) {
        return new WakeDispatchResult(false, reason, channelDetail);
    }
}
