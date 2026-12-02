package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import vagw.v1.Delivery;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RVO delivery profile 生产端门禁测试（EDD-VAGW-DSN-CR-022 §4.3 / US-038）。
 * <p>
 * 覆盖：三 stage 正例；{@code DOWNLINK_RECEIVED} 缺 ID／空 ID 拒绝；{@code WAKE_GATE}／
 * {@code SESSION_RECOVERY} absent 正例与显式 empty 拒绝；{@code MQTT_PUBLISHED}／表外／前缀变体拒绝；
 * vin≠Key；reason 语义；correlation_id 显式空拒绝。
 * </p>
 */
@DisplayName("RvoDeliveryProfileGuard 测试")
class RvoDeliveryProfileGuardTest {

    private static final String VIN = "LSGJA52U1NH000001";
    private static final String MSG = "MSG01JQ8Z3K4M5N6P7Q8R9S0T1U";

    private final RvoDeliveryProfileGuard guard = new RvoDeliveryProfileGuard();

    private Delivery.GatewayDeliveryStatus.Builder base(String stage) {
        return Delivery.GatewayDeliveryStatus.newBuilder()
                .setVin(VIN)
                .setStage(stage)
                .setOutcome(Delivery.Outcome.OUTCOME_ACCEPTED)
                .setRetryable(false)
                .setOccurredAtMs(1_764_576_781_120L);
    }

    @Test
    @DisplayName("DOWNLINK_RECEIVED：present + 非空 → 通过")
    void downlinkReceivedWithId() {
        assertDoesNotThrow(() -> guard.validate(base(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED)
                .setOriginalMessageId(MSG).build(), VIN));
    }

    @Test
    @DisplayName("DOWNLINK_RECEIVED：缺 original_message_id → 拒绝（absent 不被放过）")
    void downlinkReceivedMissingId() {
        assertEquals("original_message_id required for stage DOWNLINK_RECEIVED (absent not allowed)",
                assertThrows(IllegalArgumentException.class, () ->
                        guard.validate(base(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED).build(), VIN))
                        .getMessage());
    }

    @Test
    @DisplayName("DOWNLINK_RECEIVED：显式空串 → 拒绝（不得以空串冒充 absent）")
    void downlinkReceivedExplicitEmptyId() {
        assertThrows(IllegalArgumentException.class, () ->
                guard.validate(base(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED)
                        .setOriginalMessageId("").build(), VIN));
    }

    @Test
    @DisplayName("WAKE_GATE：absent → 通过")
    void wakeGateAbsentId() {
        assertDoesNotThrow(() -> guard.validate(base(RvoDeliveryFacts.STAGE_WAKE_GATE)
                .setOutcome(Delivery.Outcome.OUTCOME_REJECTED)
                .setReason("WAKE_NOT_SUPPORTED")
                .setRetryable(true)
                .build(), VIN));
    }

    @Test
    @DisplayName("WAKE_GATE：有真实下行 ID → 通过（不强制删除）")
    void wakeGateWithRealId() {
        assertDoesNotThrow(() -> guard.validate(base(RvoDeliveryFacts.STAGE_WAKE_GATE)
                .setOriginalMessageId(MSG)
                .setOutcome(Delivery.Outcome.OUTCOME_REJECTED)
                .setReason("WAKE_REJECTED")
                .setRetryable(false)
                .build(), VIN));
    }

    @Test
    @DisplayName("SESSION_RECOVERY：absent → 通过；显式空串 → 拒绝")
    void sessionRecoveryPresence() {
        assertDoesNotThrow(() -> guard.validate(base(RvoDeliveryFacts.STAGE_SESSION_RECOVERY)
                .setOutcome(Delivery.Outcome.OUTCOME_REJECTED)
                .setReason("SESSION_RECOVERY_TIMEOUT")
                .build(), VIN));
        assertThrows(IllegalArgumentException.class, () ->
                guard.validate(base(RvoDeliveryFacts.STAGE_SESSION_RECOVERY)
                        .setOriginalMessageId("")
                        .setOutcome(Delivery.Outcome.OUTCOME_REJECTED)
                        .setReason("SESSION_RECOVERY_TIMEOUT")
                        .build(), VIN));
    }

    @Test
    @DisplayName("MQTT_PUBLISHED 属 FOTA profile → RVO 必须拒绝")
    void fotaOnlyStageRejected() {
        assertThrows(IllegalArgumentException.class, () ->
                guard.validate(base("MQTT_PUBLISHED").setOriginalMessageId(MSG).build(), VIN));
    }

    @Test
    @DisplayName("表外 stage／前缀变体／大小写变体 → 拒绝（精确匹配）")
    void unknownAndVariantStagesRejected() {
        for (String stage : new String[]{"WAKE", "WAKE_GATE_V2", "wake_gate", " WAKE_GATE", "UNKNOWN_STAGE"}) {
            assertThrows(IllegalArgumentException.class, () ->
                    guard.validate(base(stage).build(), VIN), "stage 必须精确匹配: " + stage);
        }
    }

    @Test
    @DisplayName("vin 与 Kafka Key 不一致 → 拒绝")
    void vinKeyMismatch() {
        assertThrows(IllegalArgumentException.class, () ->
                guard.validate(base(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED)
                        .setOriginalMessageId(MSG).build(), "LSGJA52U1NH000002"));
    }

    @Test
    @DisplayName("OUTCOME_UNSPECIFIED → 拒绝")
    void unspecifiedOutcomeRejected() {
        assertThrows(IllegalArgumentException.class, () ->
                guard.validate(base(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED)
                        .setOriginalMessageId(MSG)
                        .setOutcome(Delivery.Outcome.OUTCOME_UNSPECIFIED).build(), VIN));
    }

    @Test
    @DisplayName("ACCEPTED 携带 reason → 拒绝；REJECTED 缺 reason → 拒绝")
    void reasonSemantics() {
        assertThrows(IllegalArgumentException.class, () ->
                guard.validate(base(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED)
                        .setOriginalMessageId(MSG).setReason("VEHICLE_OFFLINE").build(), VIN));
        assertThrows(IllegalArgumentException.class, () ->
                guard.validate(base(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED)
                        .setOriginalMessageId(MSG)
                        .setOutcome(Delivery.Outcome.OUTCOME_REJECTED).build(), VIN));
    }

    @Test
    @DisplayName("correlation_id 显式空串 → 拒绝")
    void explicitEmptyCorrelationId() {
        assertThrows(IllegalArgumentException.class, () ->
                guard.validate(base(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED)
                        .setOriginalMessageId(MSG).setCorrelationId("").build(), VIN));
    }
}
