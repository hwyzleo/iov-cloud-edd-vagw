package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoMetrics;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeRequest;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 唤醒受理应用服务测试（EDD-VAGW-DSN-CR-021 §5.3 / §19.2.3 S1~S8 / T021-08 / T021-09 / T021-10）。
 * <p>
 * 覆盖：默认通道 NONE → CHANNEL_NOT_CONFIGURED；幂等（通道 0 次调用）；按 VIN 合并（只派发 1 次）；
 * 限频；Redis 不可用 → fail-closed（DENIED + REDIS_UNAVAILABLE）。
 * </p>
 */
@DisplayName("WakeAppService 测试")
class WakeAppServiceTest {

    private static final String VIN = "LSGJA52U1NH000001";

    private VagwRvoProperties properties;
    private InMemoryWakeStateStore store;
    private RecordingWakeChannel channel;
    private AtomicLong now;
    private RvoMetrics metrics;

    @BeforeEach
    void setUp() {
        properties = new VagwRvoProperties();
        store = new InMemoryWakeStateStore();
        channel = new RecordingWakeChannel(WakeDispatchResult.rejected(
                WakeRejectReason.CHANNEL_NOT_CONFIGURED, NotConfiguredWakeChannel.DETAIL_WAKE_DISABLED));
        now = new AtomicLong(1_764_576_601_120L);
        metrics = new RvoMetrics();
    }

    private WakeAppService service() {
        return new WakeAppService(properties, store, channel, metrics, now::get);
    }

    private RvoWakeRequest request(String wakeRequestId, String operationId) {
        return new RvoWakeRequest(wakeRequestId, operationId, VIN, "REMOTE_OPERATION",
                1_764_576_601_100L, 45);
    }

    @Test
    @DisplayName("默认桩：accepted=false、channel=NONE、reject_reason=CHANNEL_NOT_CONFIGURED（T021-08）")
    void defaultChannelNotConfigured() {
        RvoWakeResult result = service().handle(request("WAKE1", "RMT1"));

        assertEquals("WAKE1", result.wakeRequestId());
        assertEquals("RMT1", result.operationId());
        assertEquals(VIN, result.vin());
        assertFalse(result.accepted());
        assertEquals("NONE", result.channel());
        assertEquals("CHANNEL_NOT_CONFIGURED", result.rejectReason());
        assertEquals(NotConfiguredWakeChannel.DETAIL_WAKE_DISABLED, result.detailReason());
        assertEquals(now.get(), result.occurredAtMs());
        assertEquals(1, channel.commands.size());
        // 受控词表：只允许四值
        assertTrue(List.of("CHANNEL_NOT_CONFIGURED", "DEVICE_NOT_WAKEABLE", "RATE_LIMITED", "DENIED")
                .contains(result.rejectReason()));
    }

    @Test
    @DisplayName("幂等：同 wake_request_id 重放 → 复用首次结论，通道 0 次额外调用（S5）")
    void idempotentReplay() {
        WakeAppService service = service();
        RvoWakeResult first = service.handle(request("WAKE1", "RMT1"));
        now.addAndGet(1_000L);
        RvoWakeResult replay = service.handle(request("WAKE1", "RMT1"));

        assertEquals(first.accepted(), replay.accepted());
        assertEquals(first.rejectReason(), replay.rejectReason());
        assertEquals(first.channel(), replay.channel());
        assertEquals(1, channel.commands.size(), "重放不得再次派发通道");
        assertEquals(now.get(), replay.occurredAtMs(), "回放刷新 occurred_at_ms");
    }

    @Test
    @DisplayName("按设备合并：窗口内不同 wake_request_id → 通道只派发 1 次，各自一条结果（S3，不含 merged 字段）")
    void mergeWithinWindow() {
        WakeAppService service = service();
        RvoWakeResult first = service.handle(request("WAKE1", "RMT1"));
        RvoWakeResult second = service.handle(request("WAKE2", "RMT2"));

        assertEquals(1, channel.commands.size(), "合并窗口内只派发一次通道");
        assertEquals("WAKE2", second.wakeRequestId());
        assertEquals("RMT2", second.operationId());
        assertEquals(first.accepted(), second.accepted());
        assertEquals(first.rejectReason(), second.rejectReason());
        assertEquals(first.channel(), second.channel());
    }

    @Test
    @DisplayName("合并窗口（TTL）到期后新的 wake_request_id 可再次派发")
    void mergeWindowExpiry() {        WakeAppService service = service();
        service.handle(request("WAKE1", "RMT1"));
        now.addAndGet(properties.getWake().getMergeWindowMs() + 1_000L);
        store.expire(now.get());
        service.handle(request("WAKE2", "RMT2"));

        assertEquals(2, channel.commands.size());
    }

    @Test
    @DisplayName("抢占在飞失败（并发竞态）→ 复用胜出者结论，不得二次派发通道")
    void claimConflictReusesWinner() {
        store.claimLosesToCompetitor = true;

        RvoWakeResult result = service().handle(request("WAKE1", "RMT1"));

        assertEquals("WAKE1", result.wakeRequestId());
        assertEquals("RMT1", result.operationId());
        assertFalse(result.accepted());
        assertEquals("CHANNEL_NOT_CONFIGURED", result.rejectReason());
        assertEquals(0, channel.commands.size(), "抢占失败已由胜出者派发，本请求不得重复唤醒");
    }

    @Test
    @DisplayName("限频：每设备每分钟超出上限 → RATE_LIMITED 且不派发通道")
    void perDeviceRateLimited() {
        WakeAppService service = service();
        service.handle(request("WAKE1", "RMT1"));
        service.handle(request("WAKE2", "RMT2"));
        service.handle(request("WAKE3", "RMT3"));
        RvoWakeResult fourth = service.handle(request("WAKE4", "RMT4"));

        assertFalse(fourth.accepted());
        assertEquals("RATE_LIMITED", fourth.rejectReason());
        assertEquals(1, channel.commands.size(), "限频结论不得派发通道");
    }

    @Test
    @DisplayName("全局限频超限 → RATE_LIMITED + detail=GLOBAL_RATE_LIMITED")
    void globalRateLimited() {
        properties.getWake().getRateLimit().setPerDevicePerMinute(100);
        properties.getWake().getRateLimit().setGlobalPerSecond(1);
        WakeAppService service = service();
        service.handle(request("WAKE1", "RMT1"));
        // 换 VIN 绕过设备限频与合并
        RvoWakeResult second = service.handle(
                new RvoWakeRequest("WAKE2", "RMT2", "LSGJA52U1NH000002", null, null, 45));

        assertEquals("RATE_LIMITED", second.rejectReason());
        assertEquals("GLOBAL_RATE_LIMITED", second.detailReason());
    }

    @Test
    @DisplayName("Redis 不可用 → fail-closed：DENIED + REDIS_UNAVAILABLE（S4 / T021-10）")
    void redisUnavailableFailClosed() {
        store.failResults = true;
        RvoWakeResult result = service().handle(request("WAKE1", "RMT1"));

        assertFalse(result.accepted());
        assertEquals("DENIED", result.rejectReason());
        assertEquals("REDIS_UNAVAILABLE", result.detailReason());
        assertTrue(channel.commands.isEmpty(), "依赖不可用时不得退化放行");
    }

    @Test
    @DisplayName("Redis 写入失败（结果快照）→ DENIED，不静默放行")
    void redisSaveFailureFailClosed() {
        store.failSave = true;
        RvoWakeResult result = service().handle(request("WAKE1", "RMT1"));

        assertFalse(result.accepted());
        assertEquals("DENIED", result.rejectReason());
        assertEquals("REDIS_UNAVAILABLE", result.detailReason());
    }

    @Test
    @DisplayName("通道受理：accepted=true 且 reject_reason 省略、登记未结唤醒（观测窗口）")
    void acceptedChannelRegistersPending() {
        channel = new RecordingWakeChannel(WakeDispatchResult.accepted("STUB"));
        RvoWakeResult result = service().handle(request("WAKE1", "RMT1"));

        assertTrue(result.accepted());
        assertEquals("STUB", result.channel());
        assertNull(result.rejectReason());
        Optional<RvoWakeStateStore.PendingWake> pending = store.findPending(VIN);
        assertTrue(pending.isPresent());
        assertTrue(pending.get().accepted());
        assertEquals(now.get() + 45_000L, pending.get().expiresAtMs());
    }

    @Test
    @DisplayName("未受理也登记结论，供下行离线判定选择 WAKE_NOT_SUPPORTED / WAKE_REJECTED（D-021-07）")
    void rejectedChannelRegistersConclusion() {
        service().handle(request("WAKE1", "RMT1"));

        RvoWakeStateStore.PendingWake pending = store.findPending(VIN).orElseThrow();
        assertFalse(pending.accepted());
        assertEquals("CHANNEL_NOT_CONFIGURED", pending.rejectReason());
        assertEquals("RMT1", pending.operationId());
    }

    // ------------------------------------------------------------------
    // 测试替身
    // ------------------------------------------------------------------

    /** 记录通道（test scope 专用；生产不实现真实通道，G-021-1） */
    static final class RecordingWakeChannel implements WakeChannelSpi {

        final List<WakeDispatchCommand> commands = new ArrayList<>();
        private final WakeDispatchResult result;

        RecordingWakeChannel(WakeDispatchResult result) {
            this.result = result;
        }

        @Override
        public String channel() {
            return result.accepted() ? "STUB" : "NONE";
        }

        @Override
        public WakeDispatchResult dispatch(WakeDispatchCommand cmd) {
            commands.add(cmd);
            return result;
        }
    }

    /** 内存共享状态替身（TTL 以逻辑时钟控制） */
    static final class InMemoryWakeStateStore implements RvoWakeStateStore {

        final Map<String, Snapshot<RvoWakeResult>> results = new HashMap<>();
        final Map<String, Snapshot<String>> inflight = new HashMap<>();
        final Map<String, Snapshot<Long>> rate = new HashMap<>();
        final Map<String, Snapshot<PendingWake>> pending = new HashMap<>();
        boolean failResults;
        boolean failSave;
        /** 模拟并发竞态：本实例 tryClaimInflight 失败，且胜出者已写入结论 */
        boolean claimLosesToCompetitor;

        private final AtomicLong clock = new AtomicLong(1_764_576_601_120L);

        void expire(long nowMs) {
            results.values().removeIf(s -> s.expiresAtMs <= nowMs);
            inflight.values().removeIf(s -> s.expiresAtMs <= nowMs);
            pending.values().removeIf(s -> s.expiresAtMs <= nowMs);
            clock.set(nowMs);
        }

        @Override
        public Optional<RvoWakeResult> findResult(String wakeRequestId) {
            if (failResults) {
                throw new RvoWakeStateException("redis down", null);
            }
            Snapshot<RvoWakeResult> snapshot = results.get(wakeRequestId);
            return snapshot == null ? Optional.empty() : Optional.of(snapshot.value);
        }

        @Override
        public void saveResult(RvoWakeResult result) {
            if (failSave) {
                throw new RvoWakeStateException("redis write down", null);
            }
            results.put(result.wakeRequestId(), new Snapshot<>(result, clock.get() + 600_000L));
        }

        @Override
        public Optional<String> findInflight(String vin) {
            Snapshot<String> snapshot = inflight.get(vin);
            return snapshot == null ? Optional.empty() : Optional.of(snapshot.value);
        }

        @Override
        public boolean tryClaimInflight(String vin, String wakeRequestId) {
            if (claimLosesToCompetitor) {
                String winnerId = "WAKE-WINNER";
                inflight.put(vin, new Snapshot<>(winnerId, clock.get() + 3_000L));
                results.put(winnerId, new Snapshot<>(new RvoWakeResult(winnerId, "RMT-WINNER", vin,
                        false, "NONE", "CHANNEL_NOT_CONFIGURED", NotConfiguredWakeChannel.DETAIL_WAKE_DISABLED,
                        clock.get()), clock.get() + 600_000L));
                return false;
            }
            if (inflight.containsKey(vin)) {
                return false;
            }
            inflight.put(vin, new Snapshot<>(wakeRequestId, clock.get() + 3_000L));
            return true;
        }

        @Override
        public long incrementDeviceRate(String vin) {
            Snapshot<Long> snapshot = rate.get(vin);
            long count = snapshot == null ? 1L : snapshot.value + 1;
            rate.put(vin, new Snapshot<>(count, clock.get() + 60_000L));
            return count;
        }

        @Override
        public void savePending(PendingWake value) {
            pending.put(value.vin(), new Snapshot<>(value, value.expiresAtMs() + 30_000L));
        }

        @Override
        public Optional<PendingWake> findPending(String vin) {
            Snapshot<PendingWake> snapshot = pending.get(vin);
            return snapshot == null ? Optional.empty() : Optional.of(snapshot.value);
        }

        @Override
        public void clearPending(String vin) {
            pending.remove(vin);
        }

        @Override
        public java.util.List<PendingWake> findExpired(long nowMs, int limit) {
            return pending.values().stream()
                    .map(snapshot -> snapshot.value)
                    .filter(value -> value.expiresAtMs() <= nowMs)
                    .limit(Math.max(1, limit))
                    .toList();
        }

        record Snapshot<T>(T value, long expiresAtMs) {
        }
    }
}
