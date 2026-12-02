package net.hwyz.iov.cloud.edd.vagw.infrastructure.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoMetrics;
import net.hwyz.iov.cloud.edd.vagw.config.VagwSessionFactProperties;
import net.hwyz.iov.cloud.framework.kafka.topic.KafkaTopicProvisioningStatus;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 会话恢复事实发布器（EDD-VAGW-DSN-CR-021 §4.9 / §19.3）。
 * <p>
 * 定时扫描 Outbox：仅在 Topic Provisioning READY 时发布（未 READY 不静默发送，保留待发布）；
 * Kafka Key=VIN，value 为已固化 payload；成功标记 PUBLISHED；失败按指数退避保留并可补偿，
 * 不删除、不改 event_id。发布失败只告警，不影响会话与会话恢复判定。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SessionRecoveryFactPublisher {

    private final SessionRecoveryOutboxStore store;
    private final VagwSessionFactProperties properties;
    private final KafkaTemplate<String, byte[]> kafkaTemplate;
    private final ObjectProvider<KafkaTopicProvisioningStatus> provisioningStatusProvider;
    private final RvoMetrics metrics;

    @Scheduled(fixedDelayString = "${vagw.session-fact.publish-interval-ms:5000}")
    public void publishPending() {
        if (!properties.isEnabled()) {
            return;
        }
        if (!producerTopicsReady()) {
            metrics.sessionFact("not_ready");
            return;
        }
        List<SessionRecoveryOutboxStore.PendingFact> batch;
        try {
            batch = store.claimDue(properties.getOutboxBatchSize(), properties.getLeaseTimeout());
        } catch (Exception e) {
            metrics.sessionFact("outbox_unavailable");
            log.warn("SESSION-RECOVERED | claim outbox failed: {}", e.getMessage());
            return;
        }
        for (SessionRecoveryOutboxStore.PendingFact fact : batch) {
            tryPublish(fact);
        }
    }

    private void tryPublish(SessionRecoveryOutboxStore.PendingFact fact) {
        try {
            kafkaTemplate.send(properties.getTopic(), fact.vin(),
                            fact.payload().getBytes(StandardCharsets.UTF_8))
                    .get(properties.getPublishTimeout().toMillis(), TimeUnit.MILLISECONDS);
            store.markPublished(fact.eventId(), System.currentTimeMillis());
            metrics.sessionFact("published");
        } catch (Exception e) {
            int attempts = fact.attempts() + 1;
            long nextRetryAtMs = System.currentTimeMillis() + backoff(attempts).toMillis();
            store.markRetry(fact.eventId(), attempts, nextRetryAtMs, e.getMessage());
            metrics.sessionFact("publish_failed");
            log.error("SESSION-RECOVERED | publish failed (kept for retry): eventId={}, attempts={}",
                    fact.eventId(), attempts, e);
        }
    }

    private Duration backoff(int attempts) {
        long initial = Math.max(1, properties.getPublishIntervalMs());
        int shift = Math.min(Math.max(0, attempts - 1), 6);
        return Duration.ofMillis(initial << shift);
    }

    /** Producer 就绪门禁：Topic Provisioning 未 READY 时保留 Outbox 并后台重试。 */
    private boolean producerTopicsReady() {
        KafkaTopicProvisioningStatus status = provisioningStatusProvider.getIfAvailable();
        return status == null || status.state() != KafkaTopicProvisioningStatus.State.NOT_READY;
    }
}
