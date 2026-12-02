package net.hwyz.iov.cloud.edd.vagw.application.rvo.session;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.adapter.kafka.RvoDeliveryFactProducer;
import net.hwyz.iov.cloud.edd.vagw.application.DeliveryReason;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoDeliveryFactFactory;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoDeliveryFacts;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoMetrics;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateException;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateStore;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.config.VagwSessionFactProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import vagw.v1.Delivery;

import java.util.List;

/**
 * 会话恢复观测窗口结算（EDD-VAGW-DSN-CR-021 §4.9 / §19.3）。
 * <p>
 * 唤醒已被通道受理、但观测窗口内未观测到可信会话恢复时，产出
 * {@code vagw.rvo.delivery}：{@code stage=SESSION_RECOVERY}、{@code outcome=OUTCOME_REJECTED}、
 * {@code reason=SESSION_RECOVERY_TIMEOUT}，随后清除未结登记（{@code not_dispatched} 语义）。
 * </p>
 * <p>
 * 边界：
 * <ul>
 *   <li>仅结算 {@code accepted=true} 的登记；未受理的结论已由下行 WAKE_GATE 语义表达，不重复产出；</li>
 *   <li>{@code original_message_id} 省略（EX-02），{@code correlation_id=operationId} 仅作审计；</li>
 *   <li>{@code vagw.rvo.delivery.extended-stages-enabled=false}（默认）时不产事实，仅按窗口清理登记；
 *       不得改写 stage 或写空串（EDD-VAGW-DSN-CR-022 §4.5）；</li>
 *   <li>技术事实生产失败保留登记，下一轮重试，不静默丢弃。</li>
 * </ul>
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SessionRecoverySettlementJob {

    private final VagwSessionFactProperties properties;
    private final VagwRvoProperties rvoProperties;
    private final RvoWakeStateStore wakeStateStore;
    private final RvoDeliveryFactProducer deliveryFactProducer;
    private final RvoMetrics metrics;

    @Scheduled(fixedDelayString = "${vagw.session-fact.publish-interval-ms:5000}")
    public void settleExpired() {
        if (!properties.isEnabled()) {
            return;
        }
        List<RvoWakeStateStore.PendingWake> due;
        try {
            due = wakeStateStore.findExpired(System.currentTimeMillis(), properties.getOutboxBatchSize());
        } catch (RvoWakeStateException e) {
            log.warn("SESSION-RECOVERY | expired pending scan failed: {}", e.getMessage());
            return;
        }
        for (RvoWakeStateStore.PendingWake pending : due) {
            settle(pending);
        }
    }

    private void settle(RvoWakeStateStore.PendingWake pending) {
        if (!pending.accepted()) {
            // 未受理：下行已按 WAKE_NOT_SUPPORTED / WAKE_REJECTED 表达，这里只清理登记
            clearQuietly(pending.vin());
            return;
        }
        if (!rvoProperties.getDelivery().isExtendedStagesEnabled()) {
            // 新 stage 未启用：不产事实（不得改写 stage／写空串），仅清理登记避免堆积
            metrics.deliveryFactSuppressed(RvoDeliveryFacts.STAGE_SESSION_RECOVERY);
            log.info("SESSION-RECOVERY | fact suppressed (extended stages disabled): vin={}, wakeRequestId={}",
                    LogMask.mask(pending.vin()), pending.wakeRequestId());
            clearQuietly(pending.vin());
            return;
        }
        long nowMs = System.currentTimeMillis();
        try {
            deliveryFactProducer.produce(RvoDeliveryFactFactory.rejected(
                    null,
                    pending.operationId(),
                    pending.vin(),
                    RvoDeliveryFacts.STAGE_SESSION_RECOVERY,
                    DeliveryReason.SESSION_RECOVERY_TIMEOUT,
                    nowMs), pending.vin());
            metrics.deliveryFact(RvoDeliveryFacts.STAGE_SESSION_RECOVERY,
                    Delivery.Outcome.OUTCOME_REJECTED.name(),
                    DeliveryReason.SESSION_RECOVERY_TIMEOUT.name());
            log.info("SESSION-RECOVERY | window expired, produced timeout fact: vin={}, operationId={}, "
                            + "wakeRequestId={}",
                    LogMask.mask(pending.vin()), pending.operationId(), pending.wakeRequestId());
            clearQuietly(pending.vin());
        } catch (Exception e) {
            // 保留登记，下一轮重试（不清 pending，避免丢失结算）
            log.error("SESSION-RECOVERY | timeout fact produce failed, kept for retry: vin={}, "
                    + "wakeRequestId={}", LogMask.mask(pending.vin()), pending.wakeRequestId(), e);
        }
    }

    private void clearQuietly(String vin) {
        try {
            wakeStateStore.clearPending(vin);
        } catch (RvoWakeStateException e) {
            log.warn("SESSION-RECOVERY | clear pending failed: vin={}, err={}",
                    LogMask.mask(vin), e.getMessage());
        }
    }
}
