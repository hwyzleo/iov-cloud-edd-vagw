package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

import lombok.extern.slf4j.Slf4j;

/**
 * 默认唤醒通道：未配置（EDD-VAGW-DSN-CR-021 §5.3 / §19.2.2）。
 * <p>
 * 恒返回 {@code accepted=false}、{@code channel=NONE}、{@code reject_reason=CHANNEL_NOT_CONFIGURED}；
 * {@code detail_reason} 取受控词表内的 {@code WAKE_DISABLED}（仅运维展示）。
 * </p>
 */
@Slf4j
public class NotConfiguredWakeChannel implements WakeChannelSpi {

    public static final String CHANNEL = "NONE";
    public static final String DETAIL_WAKE_DISABLED = "WAKE_DISABLED";

    private final boolean wakeEnabled;

    public NotConfiguredWakeChannel(boolean wakeEnabled) {
        this.wakeEnabled = wakeEnabled;
    }

    @Override
    public String channel() {
        return CHANNEL;
    }

    @Override
    public WakeDispatchResult dispatch(WakeDispatchCommand cmd) {
        log.info("rvo wake channel not configured: vin={}, wakeEnabled={}",
                net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask.mask(cmd.vin()), wakeEnabled);
        return WakeDispatchResult.rejected(WakeRejectReason.CHANNEL_NOT_CONFIGURED, DETAIL_WAKE_DISABLED);
    }
}
