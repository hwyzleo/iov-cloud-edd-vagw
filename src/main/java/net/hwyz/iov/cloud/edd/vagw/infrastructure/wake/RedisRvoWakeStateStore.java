package net.hwyz.iov.cloud.edd.vagw.infrastructure.wake;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateException;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateStore;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeResult;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * 唤醒共享状态 Redis 实现（EDD-VAGW-DSN-CR-021 §5.3 / §19.2.3）。
 * <p>
 * 键空间与 TTL 见 {@link RvoWakeStateStore}。任一次 Redis 访问失败都抛
 * {@link RvoWakeStateException}，由 {@code WakeAppService} fail-closed 收敛，
 * 绝不以本地缓存或无限制放行兜底（G-021-4 / S4）。
 * </p>
 * <p>
 * 禁止把 VIN / hsmUid 写进日志明文（沿用 LogMask）。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RedisRvoWakeStateStore implements RvoWakeStateStore {

    private static final String KEY_RESULT = "vagw:wake:req:";
    private static final String KEY_INFLIGHT = "vagw:wake:inflight:";
    private static final String KEY_RATE = "vagw:wake:rl:";
    private static final String KEY_PENDING = "vagw:wake:pending:";
    /** 到期索引（ZSet）：member=vin，score=expiresAtMs，供会话恢复观测窗口结算扫描 */
    private static final String KEY_PENDING_DUE = "vagw:wake:pending:due";
    private static final Duration RATE_WINDOW = Duration.ofSeconds(60);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final VagwRvoProperties rvoProperties;

    @Override
    public Optional<RvoWakeResult> findResult(String wakeRequestId) {
        try {
            String json = redisTemplate.opsForValue().get(KEY_RESULT + wakeRequestId);
            if (json == null) {
                return Optional.empty();
            }
            return Optional.of(objectMapper.readValue(json, RvoWakeResult.class));
        } catch (Exception e) {
            throw new RvoWakeStateException("wake idempotency read failed", e);
        }
    }

    @Override
    public void saveResult(RvoWakeResult result) {
        try {
            Duration ttl = rvoProperties.getWake().getIdempotencyTtl();
            redisTemplate.opsForValue().set(KEY_RESULT + result.wakeRequestId(),
                    objectMapper.writeValueAsString(result), ttl.toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            throw new RvoWakeStateException("wake idempotency write failed", e);
        }
    }

    @Override
    public Optional<String> findInflight(String vin) {
        try {
            return Optional.ofNullable(redisTemplate.opsForValue().get(KEY_INFLIGHT + vin));
        } catch (Exception e) {
            throw new RvoWakeStateException("wake inflight read failed", e);
        }
    }

    @Override
    public boolean tryClaimInflight(String vin, String wakeRequestId) {
        try {
            Boolean claimed = redisTemplate.opsForValue().setIfAbsent(KEY_INFLIGHT + vin, wakeRequestId,
                    rvoProperties.getWake().getMergeWindowMs(), TimeUnit.MILLISECONDS);
            return Boolean.TRUE.equals(claimed);
        } catch (Exception e) {
            throw new RvoWakeStateException("wake inflight claim failed", e);
        }
    }

    @Override
    public long incrementDeviceRate(String vin) {
        try {
            String key = KEY_RATE + vin;
            Long count = redisTemplate.opsForValue().increment(key);
            if (count != null && count == 1L) {
                redisTemplate.expire(key, RATE_WINDOW.toMillis(), TimeUnit.MILLISECONDS);
            }
            return count == null ? 0L : count;
        } catch (Exception e) {
            throw new RvoWakeStateException("wake device rate increment failed", e);
        }
    }

    @Override
    public void savePending(PendingWake pending) {
        try {
            long ttlMs = Math.max(0L, pending.expiresAtMs() - System.currentTimeMillis())
                    + Duration.ofSeconds(rvoProperties.getWake().getPendingTtlMarginSeconds()).toMillis();
            redisTemplate.opsForValue().set(KEY_PENDING + pending.vin(),
                    objectMapper.writeValueAsString(pending), ttlMs, TimeUnit.MILLISECONDS);
            redisTemplate.opsForZSet().add(KEY_PENDING_DUE, pending.vin(), pending.expiresAtMs());
        } catch (Exception e) {
            throw new RvoWakeStateException("wake pending write failed", e);
        }
    }

    @Override
    public Optional<PendingWake> findPending(String vin) {
        try {
            String json = redisTemplate.opsForValue().get(KEY_PENDING + vin);
            if (json == null) {
                return Optional.empty();
            }
            return Optional.of(objectMapper.readValue(json, PendingWake.class));
        } catch (Exception e) {
            throw new RvoWakeStateException("wake pending read failed", e);
        }
    }

    @Override
    public void clearPending(String vin) {
        try {
            redisTemplate.delete(KEY_PENDING + vin);
            redisTemplate.opsForZSet().remove(KEY_PENDING_DUE, vin);
        } catch (Exception e) {
            throw new RvoWakeStateException("wake pending delete failed", e);
        }
    }

    @Override
    public List<PendingWake> findExpired(long nowMs, int limit) {
        try {
            Set<String> vins = redisTemplate.opsForZSet()
                    .rangeByScore(KEY_PENDING_DUE, 0, nowMs, 0, Math.max(1, limit));
            if (vins == null || vins.isEmpty()) {
                return List.of();
            }
            List<PendingWake> result = new ArrayList<>(vins.size());
            for (String vin : vins) {
                String json = redisTemplate.opsForValue().get(KEY_PENDING + vin);
                if (json == null) {
                    // 登记已过期/被清理：顺带清理悬空索引
                    redisTemplate.opsForZSet().remove(KEY_PENDING_DUE, vin);
                    continue;
                }
                result.add(objectMapper.readValue(json, PendingWake.class));
            }
            return result;
        } catch (Exception e) {
            throw new RvoWakeStateException("wake pending due scan failed", e);
        }
    }
}
