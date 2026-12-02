package net.hwyz.iov.cloud.edd.vagw.application.rvo.session;

import com.fasterxml.jackson.databind.ObjectMapper;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoMetrics;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateException;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateStore;
import net.hwyz.iov.cloud.edd.vagw.config.VagwSessionFactProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.outbox.SessionRecoveryOutboxStore;
import net.hwyz.iov.cloud.edd.vagw.model.deviceonline.AdmissionSessionContext;
import net.hwyz.iov.cloud.edd.vagw.model.dto.MqttEventRequest;
import net.hwyz.iov.cloud.edd.vagw.model.dto.SessionRecoveryFact;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * 会话恢复事实应用服务测试（EDD-VAGW-DSN-CR-021 §4.9 / §19.3）。
 * <p>
 * 覆盖：enabled=false 零写入；publish-always=false 且无未结登记 → 零 Kafka 写入；
 * 有未结登记 → 入队并清理登记；依赖不可用/入队失败只告警，不影响会话。
 * </p>
 */
@DisplayName("SessionRecoveryAppService 测试")
class SessionRecoveryAppServiceTest {

    private static final String VIN = "LSGJA52U1NH000001";
    private static final String HSM = "HSM-01";

    private VagwSessionFactProperties properties;
    private RvoWakeStateStore stateStore;
    private SessionRecoveryOutboxStore outboxStore;
    private SessionRecoveryAppService service;

    @BeforeEach
    void setUp() {
        properties = new VagwSessionFactProperties();
        stateStore = mock(RvoWakeStateStore.class);
        outboxStore = mock(SessionRecoveryOutboxStore.class);
        service = new SessionRecoveryAppService(properties, stateStore,
                new SessionRecoveryFactFactory(new ObjectMapper()), outboxStore, new RvoMetrics());
    }

    private AdmissionSessionContext context() {
        return new AdmissionSessionContext(HSM, VIN, "cert-1", "client1", "10.0.0.1", 4, 7L,
                Instant.now().minusSeconds(5), Instant.now().plusSeconds(60), "decision-1", 7L, 1L);
    }

    private MqttEventRequest request() {
        MqttEventRequest request = new MqttEventRequest();
        request.setClientId("client1");
        request.setSessionId("sess-1");
        request.setNode("node-a");
        return request;
    }

    private RvoWakeStateStore.PendingWake pending(boolean accepted) {
        return new RvoWakeStateStore.PendingWake(VIN, "RMT1", "WAKE1", accepted, "STUB", null,
                System.currentTimeMillis() + 45_000L);
    }

    @Test
    @DisplayName("session-fact.enabled=false → 不发布（Topic 保留）")
    void disabledPublishesNothing() {
        properties.setEnabled(false);

        service.onTrustedConnected(context(), request(), Instant.now());

        verifyNoInteractions(outboxStore);
        verify(stateStore, never()).findPending(anyString());
    }

    @Test
    @DisplayName("publish-always=false 且无未结唤醒登记 → 零 Kafka 写入")
    void noPendingMeansZeroWrite() {
        when(stateStore.findPending(VIN)).thenReturn(Optional.empty());

        service.onTrustedConnected(context(), request(), Instant.now());

        verifyNoInteractions(outboxStore);
    }

    @Test
    @DisplayName("存在未结唤醒登记 → 入队一条事实并清理登记")
    void pendingProducesFactAndClearsRegistration() {
        when(stateStore.findPending(VIN)).thenReturn(Optional.of(pending(true)));
        when(outboxStore.enqueue(any(), anyString())).thenReturn(SessionRecoveryOutboxStore.EnqueueResult.ENQUEUED);

        service.onTrustedConnected(context(), request(), Instant.now());

        ArgumentCaptor<SessionRecoveryFact> captor = ArgumentCaptor.forClass(SessionRecoveryFact.class);
        verify(outboxStore).enqueue(captor.capture(), anyString());
        assertEquals(VIN, captor.getValue().vin());
        assertEquals("WAKE1", captor.getValue().wakeRequestId());
        assertEquals(SessionRecoveryFact.TYPE, captor.getValue().eventType());
        verify(stateStore).clearPending(VIN);
    }

    @Test
    @DisplayName("publish-always=true 且无登记 → 仍发布，但不清理任何登记")
    void publishAlwaysPublishesWithoutRegistration() {
        properties.setPublishAlways(true);
        when(stateStore.findPending(VIN)).thenReturn(Optional.empty());
        when(outboxStore.enqueue(any(), anyString())).thenReturn(SessionRecoveryOutboxStore.EnqueueResult.ENQUEUED);

        service.onTrustedConnected(context(), request(), Instant.now());

        ArgumentCaptor<SessionRecoveryFact> captor = ArgumentCaptor.forClass(SessionRecoveryFact.class);
        verify(outboxStore).enqueue(captor.capture(), anyString());
        assertNull(captor.getValue().wakeRequestId());
        verify(stateStore, never()).clearPending(anyString());
    }

    @Test
    @DisplayName("重复 eventId → 幂等标记 duplicate，仍清理登记（恢复已观测）")
    void duplicateStillClearsRegistration() {
        when(stateStore.findPending(VIN)).thenReturn(Optional.of(pending(true)));
        when(outboxStore.enqueue(any(), anyString()))
                .thenReturn(SessionRecoveryOutboxStore.EnqueueResult.DUPLICATE);

        service.onTrustedConnected(context(), request(), Instant.now());

        verify(stateStore).clearPending(VIN);
    }

    @Test
    @DisplayName("登记读取依赖不可用 → 不发布、不清登记（下轮可收敛）")
    void pendingUnavailableSkipsWithoutClearing() {
        when(stateStore.findPending(VIN)).thenThrow(new RvoWakeStateException("redis down", null));

        service.onTrustedConnected(context(), request(), Instant.now());

        verifyNoInteractions(outboxStore);
        verify(stateStore, never()).clearPending(anyString());
    }

    @Test
    @DisplayName("入队失败 → 只告警，不清登记、不抛出（会话不受影响）")
    void enqueueFailureDoesNotAffectSession() {
        when(stateStore.findPending(VIN)).thenReturn(Optional.of(pending(true)));
        when(outboxStore.enqueue(any(), anyString())).thenThrow(new IllegalStateException("redis down"));

        assertDoesNotThrow(() -> service.onTrustedConnected(context(), request(), Instant.now()));

        verify(stateStore, never()).clearPending(anyString());
    }
}
