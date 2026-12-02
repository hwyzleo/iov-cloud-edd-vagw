package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

/**
 * 唤醒通道 SPI（EDD-VAGW-DSN-CR-021 §5.3 / G-021-1）。
 * <p>
 * 本期只实现 {@code NONE}（{@link NotConfiguredWakeChannel}）；生产环境不实现任何真实唤醒通道
 * （短信 / 休眠唤醒 / 第三方），不引入通道计费、回执与重试。测试桩仅 test scope。
 * </p>
 * <p>
 * {@code vagw.rvo.wake.enabled=true} 且 {@code adapter≠NONE} 但无实现 Bean → 启动 fail-fast。
 * </p>
 */
public interface WakeChannelSpi {

    /** 通道标识：NONE | STUB | SMS | TBOX_SLEEP_WAKE（本期仅 NONE / STUB） */
    String channel();

    /** 派发唤醒；不得改动会话/连接/ACL/业务状态（S8） */
    WakeDispatchResult dispatch(WakeDispatchCommand cmd);
}
