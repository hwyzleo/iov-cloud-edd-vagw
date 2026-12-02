package net.hwyz.iov.cloud.edd.vagw.infrastructure.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.config.VagwSessionFactProperties;
import net.hwyz.iov.cloud.edd.vagw.model.dto.SessionRecoveryFact;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 会话恢复事实 Outbox 存储（EDD-VAGW-DSN-CR-021 §4.9 / §19.3，复用 CR-012 Outbox 范式）。
 * <p>
 * 结构：
 * <pre>
 * vagw:sessionfact:record:{eventId}   Hash：status / vin / payload / occurredAt / attempts / nextRetryAt
 * vagw:sessionfact:pending            ZSet：member=eventId，score=下次可尝试时间(ms)
 * </pre>
 * </p>
 * <p>
 * 语义：
 * <ul>
 *   <li>入队以 eventId 去重（Hash 字段 putIfAbsent 原子唯一约束），重试不产生第二业务事实；</li>
 *   <li>发布状态与 payload 固化保存，重试复用已固化 payload，不重新读取可变绑定；</li>
 *   <li>待发布索引用「租约式 score 续期」：多实例可并发读取，崩溃后租约到期自动可再取；
 *       不删除待发布项直到发布成功，因此不会丢事实（允许重复投递，消费方按 event_id 幂等）；</li>
 *   <li>发布成功后记录保留 {@code dedup-ttl} 供幂等去重，随后自然过期。</li>
 * </ul>
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SessionRecoveryOutboxStore {

    private static final String RECORD_KEY_PREFIX = "vagw:sessionfact:record:";
    private static final String PENDING_KEY = "vagw:sessionfact:pending";

    private static final String FIELD_STATUS = "status";
    private static final String FIELD_VIN = "vin";
    private static final String FIELD_PAYLOAD = "payload";
    private static final String FIELD_OCCURRED_AT = "occurredAt";
    private static final String FIELD_ATTEMPTS = "attempts";
    private static final String FIELD_NEXT_RETRY_AT = "nextRetryAt";
    private static final String FIELD_LAST_ERROR = "lastError";

    private static final String STATUS_PENDING = "PENDING";
    private static final String STATUS_PUBLISHED = "PUBLISHED";

    private final StringRedisTemplate redisTemplate;
    private final VagwSessionFactProperties properties;

    /** 入队结果 */
    public enum EnqueueResult { ENQUEUED, DUPLICATE }

    /** 待发布事实（已固化 payload） */
    public record PendingFact(String eventId, String vin, String payload, int attempts, Long nextRetryAtMs) {
    }

    /**
     * 原子入队：eventId 唯一约束（Hash 字段 putIfAbsent）；重复直接幂等返回。
     */
    public EnqueueResult enqueue(SessionRecoveryFact fact, String payloadJson) {
        String key = recordKey(fact.eventId());
        try {
            Boolean created = redisTemplate.opsForHash().putIfAbsent(key, FIELD_STATUS, STATUS_PENDING);
            if (!Boolean.TRUE.equals(created)) {
                log.debug("SESSION-RECOVERED | outbox duplicate: eventId={}", fact.eventId());
                return EnqueueResult.DUPLICATE;
            }
            redisTemplate.opsForHash().putAll(key, Map.of(
                    FIELD_VIN, fact.vin(),
                    FIELD_PAYLOAD, payloadJson,
                    FIELD_OCCURRED_AT, Long.toString(fact.occurredAtMs()),
                    FIELD_ATTEMPTS, "0"));
            redisTemplate.expire(key, properties.getDedupTtl());
            redisTemplate.opsForZSet().add(PENDING_KEY, fact.eventId(), fact.occurredAtMs());
            log.info("SESSION-RECOVERED | outbox enqueued: eventId={}, vin={}, generation={}",
                    fact.eventId(), net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask.mask(fact.vin()),
                    fact.connectionGeneration());
            return EnqueueResult.ENQUEUED;
        } catch (Exception e) {
            throw new IllegalStateException("session recovery outbox enqueue failed: " + fact.eventId(), e);
        }
    }

    /**
     * 领取到期待发布项，并对领取项做租约续期（避免多实例重复处理同一项）。
     * <p>返回项可能被其它实例并发领取（至少一次投递），消费方按 event_id 幂等。</p>
     */
    public List<PendingFact> claimDue(int limit, Duration lease) {
        long nowMs = System.currentTimeMillis();
        try {
            Set<String> ids = redisTemplate.opsForZSet()
                    .rangeByScore(PENDING_KEY, 0, nowMs, 0, Math.max(1, limit));
            if (ids == null || ids.isEmpty()) {
                return Collections.emptyList();
            }
            List<PendingFact> result = new ArrayList<>(ids.size());
            for (String eventId : ids) {
                Map<Object, Object> record = redisTemplate.opsForHash().entries(recordKey(eventId));
                if (record.isEmpty()) {
                    // 记录已过期/被清理：清理悬空索引
                    redisTemplate.opsForZSet().remove(PENDING_KEY, eventId);
                    continue;
                }
                if (STATUS_PUBLISHED.equals(record.get(FIELD_STATUS))) {
                    redisTemplate.opsForZSet().remove(PENDING_KEY, eventId);
                    continue;
                }
                Long nextRetryAt = parseLong(record.get(FIELD_NEXT_RETRY_AT));
                if (nextRetryAt != null && nextRetryAt > nowMs) {
                    // 退避未到：仅把索引推后，不参与本轮发布
                    redisTemplate.opsForZSet().add(PENDING_KEY, eventId, nextRetryAt);
                    continue;
                }
                redisTemplate.opsForZSet().add(PENDING_KEY, eventId, nowMs + lease.toMillis());
                result.add(new PendingFact(eventId,
                        (String) record.get(FIELD_VIN),
                        (String) record.get(FIELD_PAYLOAD),
                        parseInt(record.get(FIELD_ATTEMPTS)),
                        nextRetryAt));
            }
            return result;
        } catch (Exception e) {
            throw new IllegalStateException("session recovery outbox claim failed", e);
        }
    }

    /** 发布成功：标记 PUBLISHED、移出待发布索引，保留记录用于 event_id 去重。 */
    public void markPublished(String eventId, long publishedAtMs) {
        String key = recordKey(eventId);
        try {
            redisTemplate.opsForHash().putAll(key, Map.of(
                    FIELD_STATUS, STATUS_PUBLISHED,
                    FIELD_NEXT_RETRY_AT, Long.toString(publishedAtMs)));
            redisTemplate.expire(key, properties.getDedupTtl());
            redisTemplate.opsForZSet().remove(PENDING_KEY, eventId);
        } catch (Exception e) {
            log.warn("SESSION-RECOVERED | mark published failed: eventId={}, err={}", eventId, e.getMessage());
        }
    }

    /** 发布失败：记 attempts/退避时间，保留待发布（不删除、不改 eventId）。 */
    public void markRetry(String eventId, int attempts, long nextRetryAtMs, String error) {
        String key = recordKey(eventId);
        try {
            redisTemplate.opsForHash().putAll(key, Map.of(
                    FIELD_ATTEMPTS, Integer.toString(attempts),
                    FIELD_NEXT_RETRY_AT, Long.toString(nextRetryAtMs),
                    FIELD_LAST_ERROR, error == null ? "" : error));
            redisTemplate.expire(key, properties.getDedupTtl());
            redisTemplate.opsForZSet().add(PENDING_KEY, eventId, nextRetryAtMs);
        } catch (Exception e) {
            log.warn("SESSION-RECOVERED | mark retry failed: eventId={}, err={}", eventId, e.getMessage());
        }
    }

    private static String recordKey(String eventId) {
        return RECORD_KEY_PREFIX + eventId;
    }

    private static Long parseLong(Object value) {
        if (value == null) {
            return null;
        }
        try {
            return Long.parseLong(value.toString());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static int parseInt(Object value) {
        Long parsed = parseLong(value);
        return parsed == null ? 0 : parsed.intValue();
    }
}
