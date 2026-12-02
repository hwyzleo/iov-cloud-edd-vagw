package net.hwyz.iov.cloud.edd.vagw.adapter.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoMetrics;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeRequestParser;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.WakeAppService;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.kafka.EnvelopeDlqPublisher;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeRequest;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * 唤醒请求消费者（EDD-VAGW-DSN-CR-021 §19.2.1 / S1~S4）。
 * <p>
 * 消费 {@code tsp.rvo.wake}（Key=VIN，消费组 {@code edd-vagw-rvo-wake}），手动 ack：
 * <ul>
 *   <li>可解析：受理 → 生产 {@code vagw.rvo.wake} 恰一条结果 → ack；</li>
 *   <li>不可解析（缺字段 / vin≠Key / JSON 非法 / 时间非 epoch millis / timeout 越界）：
 *       <b>不产结果</b> → 写 {@code vagw.rvo.dlq.up} → ack（S2）；</li>
 *   <li>结果生产失败：有限重试后写 DLQ 并告警，不再无限重投（避免毒消息循环）。</li>
 * </ul>
 * VAGW SHALL NOT 提供任何控制类 REST 端点：唤醒入口只有本 Kafka 通道。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "vagw.rvo", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RvoWakeRequestConsumer {

    private final RvoWakeRequestParser requestParser;
    private final WakeAppService wakeAppService;
    private final RvoWakeResultProducer resultProducer;
    private final EnvelopeDlqPublisher dlqPublisher;
    private final VagwRvoProperties properties;
    private final RvoMetrics metrics;

    @KafkaListener(
            topics = "${vagw.rvo.wake.request-topic:tsp.rvo.wake}",
            groupId = "${vagw.rvo.wake.consumer-group:edd-vagw-rvo-wake}",
            containerFactory = "vagwRvoWakeKafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, byte[]> record, Acknowledgment acknowledgment) {
        byte[] value = record.value();
        RvoWakeRequestParser.Parsed parsed = requestParser.parse(value, record.key());
        if (!parsed.ok()) {
            // S2：不可解析 → 不产结果 + DLQ
            log.warn("rvo wake request unparseable: reason={}, partition={}, offset={}",
                    parsed.rejection(), record.partition(), record.offset());
            metrics.downlinkRejected("wake_request_invalid:" + parsed.rejection());
            publishDlq(record, "wake_request_invalid: " + parsed.rejection());
            acknowledgment.acknowledge();
            return;
        }

        RvoWakeRequest request = parsed.request();
        RvoWakeResult result;
        try {
            result = wakeAppService.handle(request);
        } catch (Exception e) {
            // 内部异常不得静默放行：fail-closed 为 DENIED，消息仍 ack 并产结果（S4）
            log.error("rvo wake handling error, fail-closed: vin={}, wakeRequestId={}",
                    LogMask.mask(request.vin()), request.wakeRequestId(), e);
            result = new RvoWakeResult(request.wakeRequestId(), request.operationId(), request.vin(),
                    false, "NONE", "DENIED", "REDIS_UNAVAILABLE", System.currentTimeMillis());
        }

        if (produceWithRetry(result)) {
            acknowledgment.acknowledge();
        } else {
            publishDlq(record, "wake_result_produce_failed");
            acknowledgment.acknowledge();
        }
    }

    private boolean produceWithRetry(RvoWakeResult result) {
        int attempts = Math.max(1, properties.getWake().getResultProduceRetries());
        for (int i = 0; i < attempts; i++) {
            try {
                resultProducer.produce(result);
                return true;
            } catch (Exception e) {
                log.warn("rvo wake result produce attempt {}/{} failed: wakeRequestId={}, err={}",
                        i + 1, attempts, result.wakeRequestId(), e.getMessage());
            }
        }
        log.error("rvo wake result produce exhausted retries (DLQ): wakeRequestId={}",
                result.wakeRequestId());
        return false;
    }

    private void publishDlq(ConsumerRecord<String, byte[]> record, String reason) {
        try {
            dlqPublisher.publish(properties.getUplinkDlqTopic(), record.key(), record.value(), reason);
        } catch (Exception e) {
            log.error("rvo wake DLQ publish failed: reason={}", reason, e);
        }
    }
}
