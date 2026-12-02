package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import net.hwyz.iov.cloud.edd.vagw.application.DeliveryReason;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import vagw.v1.Delivery;

import static org.junit.jupiter.api.Assertions.*;

/**
 * rvo 技术投递事实构造器测试（EDD-VAGW-DSN-CR-022 §4.4）。
 * <p>
 * 覆盖 presence 语义：{@code null} 表示 absent（不设置字段），显式空串／空白串必须 fail-fast，
 * 不得静默降级为 absent。
 * </p>
 */
@DisplayName("RvoDeliveryFactFactory 测试")
class RvoDeliveryFactFactoryTest {

    private static final String VIN = "LSGJA52U1NH000001";
    private static final String MSG = "MSG01JQ8Z3K4M5N6P7Q8R9S0T1U";

    @Test
    @DisplayName("messageId=null → absent（hasOriginalMessageId=false）")
    void nullMessageIdIsAbsent() {
        Delivery.GatewayDeliveryStatus fact = RvoDeliveryFactFactory.rejected(
                null, "RMT01", VIN, RvoDeliveryFacts.STAGE_WAKE_GATE,
                DeliveryReason.WAKE_NOT_SUPPORTED, 1_764_576_781_120L);

        assertFalse(fact.hasOriginalMessageId());
        assertEquals("", fact.getOriginalMessageId(), "getter 返回默认空串，但 presence=false");
        assertEquals(RvoDeliveryFacts.STAGE_WAKE_GATE, fact.getStage());
    }

    @Test
    @DisplayName("messageId 非空 → present")
    void nonEmptyMessageIdIsPresent() {
        for (Delivery.GatewayDeliveryStatus fact : new Delivery.GatewayDeliveryStatus[]{
                RvoDeliveryFactFactory.accepted(MSG, "RMT01", VIN,
                        RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, 1L),
                RvoDeliveryFactFactory.rejected(MSG, null, VIN,
                        RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, DeliveryReason.VEHICLE_OFFLINE, 1L),
                RvoDeliveryFactFactory.unknown(MSG, null, VIN,
                        RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, 1L)}) {
            assertTrue(fact.hasOriginalMessageId());
            assertEquals(MSG, fact.getOriginalMessageId());
        }
    }

    @Test
    @DisplayName("显式空串／空白 messageId → fail-fast（禁止以空串冒充 absent）")
    void explicitEmptyMessageIdRejected() {
        assertThrows(IllegalArgumentException.class, () -> RvoDeliveryFactFactory.accepted(
                "", "RMT01", VIN, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, 1L));
        assertThrows(IllegalArgumentException.class, () -> RvoDeliveryFactFactory.rejected(
                "   ", null, VIN, RvoDeliveryFacts.STAGE_SESSION_RECOVERY,
                DeliveryReason.SESSION_RECOVERY_TIMEOUT, 1L));
        assertThrows(IllegalArgumentException.class, () -> RvoDeliveryFactFactory.unknown(
                "", null, VIN, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, 1L));
    }

    @Test
    @DisplayName("correlationId 为空 → 不设置（absent）")
    void blankCorrelationIdIsAbsent() {
        Delivery.GatewayDeliveryStatus fact = RvoDeliveryFactFactory.accepted(
                MSG, "  ", VIN, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, 1L);
        assertFalse(fact.hasCorrelationId());
    }
}
