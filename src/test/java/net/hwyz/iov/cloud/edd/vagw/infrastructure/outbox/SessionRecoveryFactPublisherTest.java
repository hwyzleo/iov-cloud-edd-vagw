package net.hwyz.iov.cloud.edd.vagw.infrastructure.outbox;

import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoMetrics;
import net.hwyz.iov.cloud.edd.vagw.config.VagwSessionFactProperties;
import net.hwyz.iov.cloud.framework.kafka.topic.KafkaTopicProvisioningStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * 会话恢复事实发布器测试（EDD-VAGW-DSN-CR-021 §4.9）。
 * <p>
 * 覆盖：Topic 未 READY 不静默发送；发布成功标记 PUBLISHED；失败保留并退避；关闭时不扫描。
 * Key 恒为 VIN。
 * </p>
 */
@DisplayName("SessionRecoveryFactPublisher 测试")
class SessionRecoveryFactPublisherTest {

    private static final String VIN = "LSGJA52U1NH000001";

    private VagwSessionFactProperties properties;
    private SessionRecoveryOutboxStore store;
    private KafkaTemplate<String, byte[]> kafkaTemplate;
    private KafkaTopicProvisioningStatus provisioningStatus;
    private SessionRecoveryFactPublisher publisher;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        properties = new VagwSessionFactProperties();
        properties.setPublishTimeout(Duration.ofMillis(500));
        store = mock(SessionRecoveryOutboxStore.class);
        kafkaTemplate = mock(KafkaTemplate.class);
        provisioningStatus = mock(KafkaTopicProvisioningStatus.class);
        ObjectProvider<KafkaTopicProvisioningStatus> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(provisioningStatus);
        publisher = new SessionRecoveryFactPublisher(store, properties, kafkaTemplate, provider, new RvoMetrics());
    }

    private SessionRecoveryOutboxStore.PendingFact fact(String eventId) {
        return new SessionRecoveryOutboxStore.PendingFact(eventId, VIN, "{\"event_id\":\"" + eventId + "\"}", 0, null);
    }

    @Test
    @DisplayName("Topic 未 READY → 不发送、保留 Outbox")
    @SuppressWarnings("unchecked")
    void notReadySkipsPublishing() {
        when(provisioningStatus.state()).thenReturn(KafkaTopicProvisioningStatus.State.NOT_READY);

        publisher.publishPending();

        verify(store, never()).claimDue(anyInt(), any());
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    @DisplayName("发布成功 → Key=VIN、标记 PUBLISHED")
    @SuppressWarnings("unchecked")
    void publishesWithVinKeyAndMarksPublished() {
        when(provisioningStatus.state()).thenReturn(KafkaTopicProvisioningStatus.State.READY);
        when(store.claimDue(anyInt(), any())).thenReturn(List.of(fact("evt-1")));
        CompletableFuture<SendResult<String, byte[]>> ok = CompletableFuture.completedFuture(null);
        when(kafkaTemplate.send(anyString(), anyString(), any(byte[].class))).thenReturn(ok);

        publisher.publishPending();

        verify(kafkaTemplate).send(eq(properties.getTopic()), eq(VIN), any(byte[].class));
        verify(store).markPublished(eq("evt-1"), anyLong());
        verify(store, never()).markRetry(anyString(), anyInt(), anyLong(), any());
    }

    @Test
    @DisplayName("发布失败 → 标记重试并保留（不删除、不改 eventId）")
    @SuppressWarnings("unchecked")
    void failureMarksRetry() {
        when(provisioningStatus.state()).thenReturn(KafkaTopicProvisioningStatus.State.READY);
        when(store.claimDue(anyInt(), any())).thenReturn(List.of(fact("evt-2")));
        CompletableFuture<SendResult<String, byte[]>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("kafka down"));
        when(kafkaTemplate.send(anyString(), anyString(), any(byte[].class))).thenReturn(failed);

        publisher.publishPending();

        verify(store).markRetry(eq("evt-2"), eq(1), anyLong(), anyString());
        verify(store, never()).markPublished(anyString(), anyLong());
    }

    @Test
    @DisplayName("session-fact.enabled=false → 不扫描")
    void disabledDoesNothing() {
        properties.setEnabled(false);

        publisher.publishPending();

        verify(store, never()).claimDue(anyInt(), any());
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    @DisplayName("Outbox 依赖不可用 → 不抛异常")
    void storeFailureIsContained() {
        when(provisioningStatus.state()).thenReturn(KafkaTopicProvisioningStatus.State.READY);
        when(store.claimDue(anyInt(), any())).thenThrow(new IllegalStateException("redis down"));

        publisher.publishPending();

        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    @DisplayName("无 provisioning 状态 Bean（本地/单测）→ 视为可用")
    @SuppressWarnings("unchecked")
    void missingProvisioningStatusTreatedAsReady() {
        ObjectProvider<KafkaTopicProvisioningStatus> empty = mock(ObjectProvider.class);
        when(empty.getIfAvailable()).thenReturn(null);
        SessionRecoveryFactPublisher noStatus = new SessionRecoveryFactPublisher(
                store, properties, kafkaTemplate, empty, new RvoMetrics());
        when(store.claimDue(anyInt(), any())).thenReturn(List.of());

        noStatus.publishPending();

        verify(store).claimDue(anyInt(), any());
    }
}
