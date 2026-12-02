package net.hwyz.iov.cloud.edd.vagw.application.rvo.session;

import net.hwyz.iov.cloud.edd.vagw.adapter.kafka.RvoDeliveryFactProducer;
import net.hwyz.iov.cloud.edd.vagw.application.DeliveryReason;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoDeliveryFacts;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoMetrics;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateException;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateStore;
import net.hwyz.iov.cloud.edd.vagw.config.VagwSessionFactProperties;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import vagw.v1.Delivery;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * 会话恢复观测窗口结算测试（EDD-VAGW-DSN-CR-021 §4.9 / §19.3）。
 * <p>
 * 覆盖：受理后未恢复 → 产出 SESSION_RECOVERY_TIMEOUT（stage=SESSION_RECOVERY，EX-02 无
 * original_message_id）并清理登记；未受理登记不产事实只清理；生产失败保留登记待重试。
 * </p>
 */
@DisplayName("SessionRecoverySettlementJob 测试")
class SessionRecoverySettlementJobTest {

    private static final String VIN = "LSGJA52U1NH000001";

    private VagwSessionFactProperties properties;
    private VagwRvoProperties rvoProperties;
    private RvoWakeStateStore stateStore;
    private RvoDeliveryFactProducer deliveryFactProducer;
    private SessionRecoverySettlementJob job;

    @BeforeEach
    void setUp() {
        properties = new VagwSessionFactProperties();
        rvoProperties = new VagwRvoProperties();
        rvoProperties.getDelivery().setExtendedStagesEnabled(true);
        stateStore = mock(RvoWakeStateStore.class);
        deliveryFactProducer = mock(RvoDeliveryFactProducer.class);
        job = new SessionRecoverySettlementJob(properties, rvoProperties, stateStore,
                deliveryFactProducer, new RvoMetrics());
    }

    private RvoWakeStateStore.PendingWake pending(boolean accepted) {
        return new RvoWakeStateStore.PendingWake(VIN, "RMT1", "WAKE1", accepted, "STUB", null,
                System.currentTimeMillis() - 1_000L);
    }

    @Test
    @DisplayName("已受理且观测窗口到期 → SESSION_RECOVERY_TIMEOUT + stage=SESSION_RECOVERY，并清理登记")
    void expiredAcceptedPendingProducesTimeoutFact() {
        when(stateStore.findExpired(anyLong(), anyInt())).thenReturn(List.of(pending(true)));

        job.settleExpired();

        ArgumentCaptor<Delivery.GatewayDeliveryStatus> captor =
                ArgumentCaptor.forClass(Delivery.GatewayDeliveryStatus.class);
        verify(deliveryFactProducer).produce(captor.capture(), eq(VIN));
        Delivery.GatewayDeliveryStatus fact = captor.getValue();
        assertEquals(Delivery.Outcome.OUTCOME_REJECTED, fact.getOutcome());
        assertEquals(DeliveryReason.SESSION_RECOVERY_TIMEOUT.name(), fact.getReason());
        assertEquals(RvoDeliveryFacts.STAGE_SESSION_RECOVERY, fact.getStage());
        assertTrue(fact.getOriginalMessageId().isEmpty(), "EX-02：SESSION_RECOVERY 不携带 original_message_id");
        assertEquals("RMT1", fact.getCorrelationId(), "operationId 仅作审计关联");
        verify(stateStore).clearPending(VIN);
    }

    @Test
    @DisplayName("未受理登记到期 → 不产事实（下行已按 WAKE_GATE 表达），仅清理登记")
    void expiredRejectedRegistrationOnlyClears() {
        when(stateStore.findExpired(anyLong(), anyInt())).thenReturn(List.of(pending(false)));

        job.settleExpired();

        verifyNoInteractions(deliveryFactProducer);
        verify(stateStore).clearPending(VIN);
    }

    @Test
    @DisplayName("技术事实生产失败 → 保留登记待下轮重试，不静默丢弃")
    void produceFailureKeepsRegistration() {
        when(stateStore.findExpired(anyLong(), anyInt())).thenReturn(List.of(pending(true)));
        when(deliveryFactProducer.produce(any(), anyString())).thenThrow(new RuntimeException("kafka down"));

        assertDoesNotThrow(() -> job.settleExpired());

        verify(stateStore, never()).clearPending(anyString());
    }

    @Test
    @DisplayName("CR-022：extended-stages 关闭（默认）→ 不产 SESSION_RECOVERY 事实，仅按窗口清理登记")
    void extendedStagesDisabledSuppressesFactButClearsRegistration() {
        rvoProperties.getDelivery().setExtendedStagesEnabled(false);
        when(stateStore.findExpired(anyLong(), anyInt())).thenReturn(List.of(pending(true)));

        job.settleExpired();

        verifyNoInteractions(deliveryFactProducer);
        verify(stateStore).clearPending(VIN);
    }

    @Test
    @DisplayName("enabled=false → 不扫描、不产出")
    void disabledDoesNothing() {
        properties.setEnabled(false);

        job.settleExpired();

        verifyNoInteractions(stateStore, deliveryFactProducer);
    }

    @Test
    @DisplayName("到期索引依赖不可用 → 不抛异常，等待下轮")
    void scanFailureIsContained() {
        when(stateStore.findExpired(anyLong(), anyInt())).thenThrow(new RvoWakeStateException("redis down", null));

        assertDoesNotThrow(() -> job.settleExpired());

        verifyNoInteractions(deliveryFactProducer);
    }
}
