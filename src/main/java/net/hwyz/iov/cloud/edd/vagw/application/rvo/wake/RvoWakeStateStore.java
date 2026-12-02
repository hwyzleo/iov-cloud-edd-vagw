package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeResult;

import java.util.List;
import java.util.Optional;

/**
 * 唤醒共享状态存储（EDD-VAGW-DSN-CR-021 §5.3 / §19.2.3 S3~S5）。
 * <p>
 * 均为带 TTL 的共享状态（Redis），不是权威业务状态，禁用无界内存表：
 * <pre>
 * vagw:wake:req:{wakeRequestId}   结论快照（幂等，snake_case 原样回放）  TTL=wake.idempotency-ttl(10m)
 * vagw:wake:inflight:{vin}        在飞/最近唤醒 wakeRequestId（合并窗口） TTL=wake.merge-window-ms(3s)
 * vagw:wake:rl:{vin}              每设备限频计数                        TTL=60s
 * vagw:wake:pending:{vin}         唤醒登记（operation_id/结论/到期）     TTL=timeoutSeconds+30s
 * vagw:wake:pending:due           到期索引（ZSet，member=vin，score=expiresAtMs）
 * </pre>
 * </p>
 * <p>
 * 依赖不可用时实现必须抛 {@link RvoWakeStateException}（调用方 fail-closed：accepted=false +
 * {@code reject_reason=DENIED} + {@code detail_reason=REDIS_UNAVAILABLE}），绝不退化为无限制放行。
 * </p>
 */
public interface RvoWakeStateStore {

    /** 幂等查询：该 wake_request_id 是否已有结论 */
    Optional<RvoWakeResult> findResult(String wakeRequestId) throws RvoWakeStateException;

    /** 幂等写入结论快照（TTL = wake.idempotency-ttl） */
    void saveResult(RvoWakeResult result) throws RvoWakeStateException;

    /** 读取在飞/最近唤醒的 wakeRequestId（合并窗口内） */
    Optional<String> findInflight(String vin) throws RvoWakeStateException;

    /** 抢占在飞标记（合并窗口）：true 表示本次可派发通道 */
    boolean tryClaimInflight(String vin, String wakeRequestId) throws RvoWakeStateException;

    /** 每设备限频计数（60s 窗口） */
    long incrementDeviceRate(String vin) throws RvoWakeStateException;

    /** 登记未结唤醒（会话恢复观测窗口） */
    void savePending(PendingWake pending) throws RvoWakeStateException;

    /** 查询未结唤醒登记（下行离线判定时用于选择 WAKE_NOT_SUPPORTED / WAKE_REJECTED） */
    Optional<PendingWake> findPending(String vin) throws RvoWakeStateException;

    /** 清除未结唤醒登记（会话恢复或观测窗口到期） */
    void clearPending(String vin) throws RvoWakeStateException;

    /**
     * 列出已到期（{@code expiresAtMs <= nowMs}）的未结唤醒登记，用于会话恢复观测窗口结算。
     * <p>仅作为调度索引，不改变登记本身；调用方结算成功后负责 {@link #clearPending(String)}。</p>
     */
    List<PendingWake> findExpired(long nowMs, int limit) throws RvoWakeStateException;

    /**
     * 未结唤醒登记（非权威业务状态，仅用于技术事实 reason 选择与观测窗口）。
     */
    record PendingWake(
            String vin,
            String operationId,
            String wakeRequestId,
            boolean accepted,
            String channel,
            String rejectReason,
            long expiresAtMs) {
    }
}
