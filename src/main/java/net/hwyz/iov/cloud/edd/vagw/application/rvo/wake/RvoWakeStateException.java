package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

/**
 * 唤醒共享状态不可用（Redis 故障）。
 * <p>
 * 语义：fail-closed —— 唤醒结论落为 {@code accepted=false} + {@code reject_reason=DENIED} +
 * {@code detail_reason=REDIS_UNAVAILABLE}，消息照常 ack 并产结果（S4）。raw 804021 在
 * CR-021 §4.5 登记为 RESERVED，不在任何对外字段中使用。
 * </p>
 */
public class RvoWakeStateException extends RuntimeException {

    public RvoWakeStateException(String message, Throwable cause) {
        super(message, cause);
    }
}
