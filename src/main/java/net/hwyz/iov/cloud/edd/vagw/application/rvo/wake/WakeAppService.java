package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoMetrics;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeRequest;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeResult;

import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * 唤醒受理应用服务（EDD-VAGW-DSN-CR-021 §5.3 / §19.2.3 S1~S8）。
 * <p>
 * 入口为 Kafka（{@code tsp.rvo.wake}），VAGW SHALL NOT 提供任何控制类 REST 端点。本服务：
 * <ul>
 *   <li>不做业务决策：不查操作状态、不判车辆可执行性、不改会话/ACL/连接/业务状态（S8 / D-021-05）；</li>
 *   <li>按设备合并（merge-window 内不同 wake_request_id 只派发一次通道，各自产一条结果，结果不含 merged）；</li>
 *   <li>幂等（同 wake_request_id 重放复用首次结论，通道调用 0 次）；</li>
 *   <li>限频（每设备 3/min + 全局 50/s）；依赖不可用 → fail-closed（DENIED + REDIS_UNAVAILABLE）。</li>
 * </ul>
 * </p>
 */
@Slf4j
public class WakeAppService {

    /** 受控 detail_reason 词表（仅运维展示，TSP/App SHALL NOT 据此判定） */
    public static final String DETAIL_REDIS_UNAVAILABLE = "REDIS_UNAVAILABLE";
    public static final String DETAIL_GLOBAL_RATE_LIMITED = "GLOBAL_RATE_LIMITED";
    public static final String DETAIL_WAKE_DISABLED = "WAKE_DISABLED";

    private final VagwRvoProperties properties;
    private final RvoWakeStateStore stateStore;
    private final WakeChannelSpi channel;
    private final RvoMetrics metrics;
    private final LongSupplier clock;
    private final GlobalRateLimiter globalRateLimiter;

    public WakeAppService(VagwRvoProperties properties,
                          RvoWakeStateStore stateStore,
                          WakeChannelSpi channel,
                          RvoMetrics metrics,
                          LongSupplier clock) {
        this.properties = properties;
        this.stateStore = stateStore;
        this.channel = channel;
        this.metrics = metrics;
        this.clock = clock;
        this.globalRateLimiter = new GlobalRateLimiter(
                properties.getWake().getRateLimit().getGlobalPerSecond(), clock);
    }

    /**
     * 受理一次唤醒请求并返回结论（调用方负责生产 {@code vagw.rvo.wake}）。
     */
    public RvoWakeResult handle(RvoWakeRequest request) {
        long now = clock.getAsLong();

        // 1. 幂等：同 wake_request_id 重放 → 复用首次结论，通道 0 次调用（S5）
        try {
            Optional<RvoWakeResult> prior = stateStore.findResult(request.wakeRequestId());
            if (prior.isPresent()) {
                RvoWakeResult replayed = prior.get().replayFor(request, now);
                log.info("rvo wake idempotent replay: wakeRequestId={}, accepted={}, channel={}",
                        request.wakeRequestId(), replayed.accepted(), replayed.channel());
                metrics.wakeResult("replay", replayed.rejectReason());
                return replayed;
            }
        } catch (RvoWakeStateException e) {
            return denied(request, DETAIL_REDIS_UNAVAILABLE, now, e);
        }

        try {
            // 2. 限频：每设备（60s 窗口）
            long deviceCount = stateStore.incrementDeviceRate(request.vin());
            if (deviceCount > properties.getWake().getRateLimit().getPerDevicePerMinute()) {
                log.warn("rvo wake rate limited (per device): vin={}, count={}",
                        LogMask.mask(request.vin()), deviceCount);
                return persist(rejected(request, WakeRejectReason.RATE_LIMITED, null, now));
            }
            // 3. 限频：全局（进程内滑窗，每实例）
            if (!globalRateLimiter.tryAcquire()) {
                log.warn("rvo wake rate limited (global): vin={}", LogMask.mask(request.vin()));
                return persist(rejected(request, WakeRejectReason.RATE_LIMITED,
                        DETAIL_GLOBAL_RATE_LIMITED, now));
            }

            // 4. 合并：窗口内该 VIN 已有在飞唤醒 → 复用其结论，不新增派发（S3）
            Optional<String> inflight = stateStore.findInflight(request.vin());
            if (inflight.isPresent() && !inflight.get().equals(request.wakeRequestId())) {
                Optional<RvoWakeResult> merged = stateStore.findResult(inflight.get());
                if (merged.isPresent()) {
                    RvoWakeResult reused = merged.get().replayFor(request, now);
                    log.info("rvo wake merged into inflight: vin={}, inflight={}, wakeRequestId={}",
                            LogMask.mask(request.vin()), inflight.get(), request.wakeRequestId());
                    metrics.wakeResult("merged", reused.rejectReason());
                    return persist(reused);
                }
                // 在飞结论尚未落库：为保证 S1（每请求恰一条结果）不阻塞、不丢结果，
                // 退化为独立派发（仅窄窗口竞态，登记为残余风险 R-021-10）。
                metrics.wakeMergeFallback();
            } else if (!stateStore.tryClaimInflight(request.vin(), request.wakeRequestId())) {
                // 抢占失败 = 其它实例/线程已在窗口内胜出：必须复用胜出者的结论，
                // 不得忽略返回值继续派发通道（否则同 VIN 会被重复唤醒）。
                Optional<String> winner = stateStore.findInflight(request.vin());
                Optional<RvoWakeResult> claimed = winner.isEmpty()
                        ? Optional.empty() : stateStore.findResult(winner.get());
                if (claimed.isPresent()) {
                    RvoWakeResult reused = claimed.get().replayFor(request, now);
                    log.info("rvo wake merged on claim conflict: vin={}, winner={}, wakeRequestId={}",
                            LogMask.mask(request.vin()), winner.get(), request.wakeRequestId());
                    metrics.wakeResult("merged", reused.rejectReason());
                    return persist(reused);
                }
                // 胜出者结论尚未落库：保持 S1 不丢结果，退化为独立派发（R-021-10 残余风险）。
                metrics.wakeMergeFallback();
            }

            // 5. 派发通道（默认 NONE → CHANNEL_NOT_CONFIGURED）
            WakeDispatchResult dispatch = channel.dispatch(toCommand(request));
            RvoWakeResult result = toResult(request, dispatch, now);
            stateStore.saveResult(result);
            if (result.accepted()) {
                // 已受理才登记未结唤醒（会话恢复观测窗口）；未受理不登记
                stateStore.savePending(new RvoWakeStateStore.PendingWake(
                        request.vin(), request.operationId(), request.wakeRequestId(),
                        true, result.channel(), null,
                        now + request.timeoutSeconds() * 1000L));
            } else {
                // 唤醒结论用于后续该 operation_id 下行离线判定（D-021-07）
                stateStore.savePending(new RvoWakeStateStore.PendingWake(
                        request.vin(), request.operationId(), request.wakeRequestId(),
                        false, result.channel(), result.rejectReason(),
                        now + request.timeoutSeconds() * 1000L));
            }
            log.info("rvo wake handled: vin={}, wakeRequestId={}, accepted={}, channel={}, rejectReason={}",
                    LogMask.mask(request.vin()), request.wakeRequestId(), result.accepted(),
                    result.channel(), result.rejectReason());
            metrics.wakeResult(result.accepted() ? "accepted" : "rejected", result.rejectReason());
            return result;
        } catch (RvoWakeStateException e) {
            return denied(request, DETAIL_REDIS_UNAVAILABLE, now, e);
        }
    }

    /** 供下行离线判定使用的未结唤醒结论（Redis 故障时视为无登记，reason 退化为 VEHICLE_OFFLINE） */
    public Optional<RvoWakeStateStore.PendingWake> findPending(String vin) {
        try {
            return stateStore.findPending(vin);
        } catch (RvoWakeStateException e) {
            log.warn("rvo wake pending read failed, treat as no registration: vin={}, err={}",
                    LogMask.mask(vin), e.getMessage());
            return Optional.empty();
        }
    }

    // ------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------

    private RvoWakeResult persist(RvoWakeResult result) {
        try {
            stateStore.saveResult(result);
        } catch (RvoWakeStateException e) {
            log.warn("rvo wake result snapshot persist failed: wakeRequestId={}, err={}",
                    result.wakeRequestId(), e.getMessage());
        }
        metrics.wakeResult(result.accepted() ? "accepted" : "rejected", result.rejectReason());
        return result;
    }

    private RvoWakeResult denied(RvoWakeRequest request, String detail, long now, Exception cause) {
        log.error("rvo wake dependency unavailable, fail-closed: vin={}, wakeRequestId={}",
                LogMask.mask(request.vin()), request.wakeRequestId(), cause);
        RvoWakeResult result = rejected(request, WakeRejectReason.DENIED, detail, now);
        try {
            stateStore.saveResult(result);
        } catch (RvoWakeStateException ignored) {
            // 依赖仍不可用：结论照常回给调用方（消息 ack 并产结果，S4）
        }
        metrics.wakeResult("denied", WakeRejectReason.DENIED.name());
        return result;
    }

    private WakeDispatchCommand toCommand(RvoWakeRequest request) {
        long requestedAtMs = request.requestedAtMs() != null ? request.requestedAtMs() : clock.getAsLong();
        return new WakeDispatchCommand(request.wakeRequestId(), null, request.vin(),
                request.operationId(), request.reason(), requestedAtMs, request.timeoutSeconds());
    }

    private RvoWakeResult toResult(RvoWakeRequest request, WakeDispatchResult dispatch, long now) {
        WakeRejectReason reason = dispatch.rejectReason();
        return new RvoWakeResult(request.wakeRequestId(), request.operationId(), request.vin(),
                dispatch.accepted(), channel.channel(),
                dispatch.accepted() || reason == null ? null : reason.name(),
                dispatch.accepted() ? null : dispatch.channelDetail(),
                now);
    }

    private RvoWakeResult rejected(RvoWakeRequest request, WakeRejectReason reason, String detail, long now) {
        return new RvoWakeResult(request.wakeRequestId(), request.operationId(), request.vin(),
                false, channel.channel(), reason.name(), detail, now);
    }

    /**
     * 全局限频：进程内 1 秒滑窗（有界，每实例；不需要跨实例一致，§5.3）。
     */
    static final class GlobalRateLimiter {

        private final int permitsPerSecond;
        private final LongSupplier clock;
        private long currentSecond = -1L;
        private int used;

        GlobalRateLimiter(int permitsPerSecond, LongSupplier clock) {
            this.permitsPerSecond = Math.max(1, permitsPerSecond);
            this.clock = clock;
        }

        synchronized boolean tryAcquire() {
            long second = clock.getAsLong() / 1000L;
            if (second != currentSecond) {
                currentSecond = second;
                used = 0;
            }
            if (used >= permitsPerSecond) {
                return false;
            }
            used++;
            return true;
        }
    }
}
