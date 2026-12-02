package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import net.hwyz.iov.cloud.edd.vagw.application.DeliveryReason;
import vagw.v1.Delivery;

/**
 * rvo 技术投递事实构造器（EDD-VAGW-DSN-CR-021 §5.2 / §18.3 / §18.8）。
 * <p>
 * 语义唯一来源仍是 PAR-PROTO {@code vagw.v1.Delivery.GatewayDeliveryStatus}（与 FOTA 同一 message），
 * 本类只负责按 rvo 语境填充 proto 字段；wire 编码（JSON）由
 * {@code adapter.kafka.RvoDeliveryFactProducer} 负责，禁止在应用层出现 wire DTO / Outcome 别名 /
 * JSON fallback（G-021-7）。
 * </p>
 * <p>
 * EX-02（{@code original_message_id} 可缺失）：{@code messageId} 为空时<b>不设置</b>该字段
 * （生产者侧省略该键，不写空串、不以 wake_request_id 顶替）。
 * </p>
 */
public final class RvoDeliveryFactFactory {

    private RvoDeliveryFactFactory() {
    }

    /** OUTCOME_ACCEPTED（仅技术接管；reason/retry_after_ms 省略） */
    public static Delivery.GatewayDeliveryStatus accepted(String messageId, String correlationId,
                                                          String vin, String stage, long occurredAtMs) {
        Delivery.GatewayDeliveryStatus.Builder b = base(messageId, correlationId, vin, stage, occurredAtMs)
                .setOutcome(Delivery.Outcome.OUTCOME_ACCEPTED)
                .setRetryable(false);
        return b.build();
    }

    /** OUTCOME_REJECTED + 技术原因（reason 必填；retry_after_ms 按原因可省略） */
    public static Delivery.GatewayDeliveryStatus rejected(String messageId, String correlationId,
                                                          String vin, String stage,
                                                          DeliveryReason reason, long occurredAtMs) {
        Delivery.GatewayDeliveryStatus.Builder b = base(messageId, correlationId, vin, stage, occurredAtMs)
                .setOutcome(Delivery.Outcome.OUTCOME_REJECTED)
                .setReason(reason.name())
                .setRetryable(reason.isRetryable());
        if (reason.getRetryAfterMs() != null) {
            b.setRetryAfterMs(reason.getRetryAfterMs());
        }
        return b.build();
    }

    /**
     * OUTCOME_UNKNOWN（结果未知）：不引入第 5 个 DeliveryReason，reason 省略、retryable=false，
     * 内部错误码 804023；严禁退化为 VEHICLE_OFFLINE。
     */
    public static Delivery.GatewayDeliveryStatus unknown(String messageId, String correlationId,
                                                         String vin, String stage, long occurredAtMs) {
        return base(messageId, correlationId, vin, stage, occurredAtMs)
                .setOutcome(Delivery.Outcome.OUTCOME_UNKNOWN)
                .setRetryable(false)
                .build();
    }

    private static Delivery.GatewayDeliveryStatus.Builder base(String messageId, String correlationId,
                                                               String vin, String stage, long occurredAtMs) {
        Delivery.GatewayDeliveryStatus.Builder b = Delivery.GatewayDeliveryStatus.newBuilder()
                .setVin(vin)
                .setStage(stage)
                .setOccurredAtMs(occurredAtMs);
        if (messageId != null && !messageId.isBlank()) {
            b.setOriginalMessageId(messageId);
        }
        if (correlationId != null && !correlationId.isBlank()) {
            b.setCorrelationId(correlationId);
        }
        return b;
    }
}
