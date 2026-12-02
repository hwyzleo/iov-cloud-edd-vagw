package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import org.springframework.stereotype.Component;
import vagw.v1.Delivery;

import java.util.Set;

/**
 * RVO delivery profile 生产端门禁（EDD-VAGW-DSN-CR-022 §4.3，US-038）。
 * <p>
 * 语义 SSOT 是 PAR-PROTO {@code vagw.v1.GatewayDeliveryStatus}；Topic/stage/条件 presence 的机器清单是
 * {@code verify/vagw-delivery-profiles.json}（VAGW 侧为同版镜像）。本类只做<b>生产前</b>校验，
 * 不做 wire 编码，也不引入第二套 DTO。
 * </p>
 * <p>
 * 关键语义（不可放宽）：
 * <ul>
 *   <li>{@code stage} 精确落在 RVO 集合内，禁止 {@code MQTT_PUBLISHED}、通配、前缀匹配、trim 与大小写折叠；</li>
 *   <li>{@code DOWNLINK_RECEIVED} 必须 {@code hasOriginalMessageId()} 且非空；</li>
 *   <li>{@code WAKE_GATE}／{@code SESSION_RECOVERY} 允许 absent，但显式空串一律拒绝；</li>
 *   <li>显式空串不得用于模拟 absent（PAR-PROTO-DSN-CR-013 §4.2）。</li>
 * </ul>
 * </p>
 */
@Component
public class RvoDeliveryProfileGuard {

    /** RVO profile 受控 stage（精确匹配，不做任何归一化） */
    public static final Set<String> RVO_STAGES = Set.of(
            RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED,
            RvoDeliveryFacts.STAGE_WAKE_GATE,
            RvoDeliveryFacts.STAGE_SESSION_RECOVERY);

    /** 必须携带 original_message_id 的 stage */
    public static final Set<String> REQUIRED_NON_EMPTY_ID_STAGES = Set.of(
            RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED);

    /** 允许 absent original_message_id 的 stage */
    public static final Set<String> ABSENT_ALLOWED_ID_STAGES = Set.of(
            RvoDeliveryFacts.STAGE_WAKE_GATE,
            RvoDeliveryFacts.STAGE_SESSION_RECOVERY);

    /**
     * 校验一条待生产的 RVO 技术事实。
     *
     * @param status      proto 事实（不得为 null）
     * @param kafkaKeyVin Kafka Key，必须等于 {@code status.vin}
     * @throws IllegalArgumentException 任一 profile 规则不满足（fail-closed）
     */
    public void validate(Delivery.GatewayDeliveryStatus status, String kafkaKeyVin) {
        if (status == null) {
            throw new IllegalArgumentException("delivery status must not be null");
        }
        String stage = status.getStage();
        if (!RVO_STAGES.contains(stage)) {
            throw new IllegalArgumentException("stage not allowed by rvo delivery profile: " + stage);
        }
        if (status.getOutcome() == Delivery.Outcome.OUTCOME_UNSPECIFIED) {
            throw new IllegalArgumentException("OUTCOME_UNSPECIFIED is forbidden on the wire");
        }

        String vin = status.getVin();
        if (vin == null || vin.isBlank()) {
            throw new IllegalArgumentException("vin must be present and non-empty");
        }
        if (kafkaKeyVin == null || !kafkaKeyVin.equals(vin)) {
            throw new IllegalArgumentException("delivery vin must equal kafka key");
        }

        validateOriginalMessageId(stage, status);
        validateCorrelationId(status);
        validateReason(status);
    }

    private void validateOriginalMessageId(String stage, Delivery.GatewayDeliveryStatus status) {
        if (!status.hasOriginalMessageId()) {
            if (!ABSENT_ALLOWED_ID_STAGES.contains(stage)) {
                throw new IllegalArgumentException(
                        "original_message_id required for stage " + stage + " (absent not allowed)");
            }
            return;
        }
        if (status.getOriginalMessageId().isBlank()) {
            throw new IllegalArgumentException(
                    "explicit empty original_message_id forbidden (use absent); stage " + stage);
        }
    }

    private void validateCorrelationId(Delivery.GatewayDeliveryStatus status) {
        if (status.hasCorrelationId() && status.getCorrelationId().isBlank()) {
            throw new IllegalArgumentException("explicit empty correlation_id forbidden (use absent)");
        }
    }

    private void validateReason(Delivery.GatewayDeliveryStatus status) {
        String reason = status.getReason();
        if (status.getOutcome() == Delivery.Outcome.OUTCOME_REJECTED) {
            if (reason == null || reason.isBlank()) {
                throw new IllegalArgumentException("reason is required for OUTCOME_REJECTED");
            }
            return;
        }
        if (reason != null && !reason.isEmpty()) {
            throw new IllegalArgumentException(
                    "reason must be omitted for " + status.getOutcome().name());
        }
    }
}
