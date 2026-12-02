package net.hwyz.iov.cloud.edd.vagw.application.rvo.session;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoMetrics;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateException;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateStore;
import net.hwyz.iov.cloud.edd.vagw.config.VagwSessionFactProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.outbox.SessionRecoveryOutboxStore;
import net.hwyz.iov.cloud.edd.vagw.model.deviceonline.AdmissionSessionContext;
import net.hwyz.iov.cloud.edd.vagw.model.dto.MqttEventRequest;
import net.hwyz.iov.cloud.edd.vagw.model.dto.SessionRecoveryFact;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Locale;
import java.util.Optional;

/**
 * 会话恢复事实应用服务（EDD-VAGW-DSN-CR-021 §4.9 / §19.3）。
 * <p>
 * 触发条件：可信 {@code client.connected}（ALLOW + 准入快照未过期 + generation 当前，由
 * {@code MqttConnectionEventHandler} 判定）且该 VIN 存在未结唤醒登记
 * （{@code vagw:wake:pending:{vin}}）时产出一条 {@code vagw.session.recovered}。
 * </p>
 * <p>
 * 不变量：
 * <ul>
 *   <li>{@code session-fact.enabled=false} → 不发布（Topic 保留，不删除）；</li>
 *   <li>{@code publish-always=false} 且无未结登记 → 零 Kafka 写入；</li>
 *   <li>发布/入队失败只告警，<b>不回滚会话</b>、不影响上线钩子结果；</li>
 *   <li>event_id 唯一约束 + Outbox 保证至少一次投递幂等；</li>
 *   <li>与本事实无关的安全事实 {@code vagw.device.online} 不受影响，不双写。</li>
 * </ul>
 * </p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SessionRecoveryAppService {

    private final VagwSessionFactProperties properties;
    private final RvoWakeStateStore wakeStateStore;
    private final SessionRecoveryFactFactory factFactory;
    private final SessionRecoveryOutboxStore outboxStore;
    private final RvoMetrics metrics;

    /**
     * 可信 connected 观测入口。
     *
     * @param context    本次连接的准入快照（调用方已完成 ALLOW / 未过期 / generation 当前校验）
     * @param request    EMQX 事件请求
     * @param receivedAt VAGW 接收时刻
     */
    public void onTrustedConnected(AdmissionSessionContext context, MqttEventRequest request, Instant receivedAt) {
        if (!properties.isEnabled()) {
            metrics.sessionFact("disabled");
            return;
        }
        String vin = normalize(context.vin());
        if (vin == null) {
            metrics.sessionFact("vin_missing");
            log.warn("SESSION-RECOVERED | admission snapshot has no vin, skip: hsmUidDigest={}",
                    SessionRecoveryFactFactory.identityDigest(context.hsmUid()));
            return;
        }

        Optional<RvoWakeStateStore.PendingWake> pending;
        try {
            pending = wakeStateStore.findPending(vin);
        } catch (RvoWakeStateException e) {
            // 依赖不可用：不发布、不清登记（下轮 connected 或结算任务仍可收敛）
            metrics.sessionFact("pending_unavailable");
            log.warn("SESSION-RECOVERED | pending read failed, skip publish: vin={}, err={}",
                    LogMask.mask(vin), e.getMessage());
            return;
        }

        if (pending.isEmpty() && !properties.isPublishAlways()) {
            metrics.sessionFact("not_registered");
            return;
        }

        SessionRecoveryFact fact = factFactory.create(context, request,
                pending.map(RvoWakeStateStore.PendingWake::wakeRequestId).orElse(null), receivedAt);
        try {
            String payload = factFactory.toJson(fact);
            SessionRecoveryOutboxStore.EnqueueResult result = outboxStore.enqueue(fact, payload);
            metrics.sessionFact(result == SessionRecoveryOutboxStore.EnqueueResult.DUPLICATE
                    ? "duplicate" : "enqueued");
        } catch (Exception e) {
            // 只告警：会话恢复事实失败不得影响已建立的可信会话
            metrics.sessionFact("outbox_failed");
            log.error("SESSION-RECOVERED | outbox enqueue failed (session unaffected): eventId={}, vin={}",
                    fact.eventId(), LogMask.mask(vin), e);
            return;
        }

        if (pending.isPresent()) {
            try {
                wakeStateStore.clearPending(vin);
            } catch (RvoWakeStateException e) {
                log.warn("SESSION-RECOVERED | clear pending failed: vin={}, err={}",
                        LogMask.mask(vin), e.getMessage());
            }
        }
    }

    private static String normalize(String value) {
        if (value == null) {
            return null;
        }
        String normalized = value.trim().toUpperCase(Locale.ROOT);
        return normalized.isEmpty() ? null : normalized;
    }
}
