package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

/**
 * 唤醒通道派发命令（EDD-VAGW-DSN-CR-021 §5.3 SPI）。
 * <p>
 * 时间字段为 epoch millis（与报文契约同口径，§19.2），不使用 ISO-8601。
 * {@code hsmUid} 在通道解析不可用时可为空（本期 adapter=NONE 不消费该字段）。
 * </p>
 */
public record WakeDispatchCommand(
        String wakeRequestId,
        String hsmUid,
        String vin,
        String operationId,
        String reason,
        long requestedAtMs,
        int timeoutSeconds) {
}
