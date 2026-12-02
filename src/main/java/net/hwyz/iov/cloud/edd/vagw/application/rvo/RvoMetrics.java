package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * rvo 可观测计数器（EDD-VAGW-DSN-CR-021 §18.5 / §19.7）。
 * <p>
 * 项目未引入 micrometer/actuator，沿用内存计数器 + 结构化日志范式；接入 Prometheus 时按同名 metric 透传。
 * </p>
 * <p>
 * 标签必须有界：禁止 VIN / hsmUid / sessionId / payload_type / payload.reasonCode 作为标签
 * （§18.9 / §19.5）；kind 只观测 mismatch 布尔。
 * </p>
 */
@Slf4j
@Component
public class RvoMetrics {

    private final Map<String, AtomicLong> counters = new ConcurrentHashMap<>();

    private void increment(String name) {
        counters.computeIfAbsent(name, key -> new AtomicLong()).incrementAndGet();
    }

    /** message_kind 观测（SHALL NOT 参与拒收）：仅统计与约定不一致的条数 */
    public void kindObserved(String direction, boolean mismatch) {
        increment("rvo_kind_observed{direction=" + direction + ",mismatch=" + mismatch + "}");
        if (mismatch) {
            log.info("rvo message_kind differs from convention (observed only, not rejected): direction={}",
                    direction);
        }
    }

    /** 技术投递事实计数 */
    public void deliveryFact(String stage, String outcome, String reason) {
        increment("rvo_delivery_fact_total{stage=" + stage + ",outcome=" + outcome
                + ",reason=" + nullSafe(reason) + "}");
    }

    /**
     * 新 stage 事实被开关抑制（{@code vagw.rvo.delivery.extended-stages-enabled=false}）。
     * <p>只计数不产出：禁止以此为由改写 stage、写空串或降级成其他 stage（EDD-VAGW-DSN-CR-022 §4.5）。</p>
     */
    public void deliveryFactSuppressed(String stage) {
        increment("rvo_delivery_fact_suppressed_total{stage=" + stage + "}");
    }

    /** 唤醒结果计数（accepted / rejected / replay / merged / denied） */
    public void wakeResult(String result, String rejectReason) {
        increment("rvo_wake_result_total{result=" + result + ",reject_reason=" + nullSafe(rejectReason) + "}");
    }

    /** 合并回退（在飞结论缺失导致独立派发），仅窄窗口竞态 */
    public void wakeMergeFallback() {
        increment("rvo_wake_merge_fallback_total");
    }

    /** 会话恢复事实计数（disabled / not_registered / enqueued / duplicate / outbox_failed /
     *  published / publish_failed / not_ready / pending_unavailable / vin_missing） */
    public void sessionFact(String result) {
        increment("rvo_session_fact_total{result=" + result + "}");
    }

    /** 上行拒绝（有界 reason） */
    public void uplinkRejected(String reason) {
        increment("rvo_uplink_rejected_total{reason=" + reason + "}");
    }

    /** 下行拒绝/DLQ（有界 reason） */
    public void downlinkRejected(String reason) {
        increment("rvo_downlink_rejected_total{reason=" + reason + "}");
    }

    public long get(String name) {
        AtomicLong value = counters.get(name);
        return value == null ? 0L : value.get();
    }

    public Map<String, Long> snapshot() {
        Map<String, Long> result = new ConcurrentHashMap<>();
        counters.forEach((k, v) -> result.put(k, v.get()));
        return result;
    }

    private static String nullSafe(String value) {
        return value == null || value.isBlank() ? "none" : value;
    }
}
