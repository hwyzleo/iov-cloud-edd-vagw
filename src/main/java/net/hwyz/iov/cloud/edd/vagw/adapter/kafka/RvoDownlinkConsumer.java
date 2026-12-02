package net.hwyz.iov.cloud.edd.vagw.adapter.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoDownlinkService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * rvo 下行 Kafka 消费者（EDD-VAGW-DSN-CR-021 §4.1 / §18.3）。
 * <p>
 * 消费 {@code tsp.rvo.downlink}（Key=VIN，消费组 {@code edd-vagw-rvo-downlink}），手动 ack：
 * offset 仅在 Inbox ＋ 技术投递事实可靠收敛后提交；处理异常不提交，交由 Kafka 重投。
 * Topic / 消费组全部来自 {@code vagw.rvo.*} 配置，禁止复用 FOTA 常量（防串流，D-021-02）。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "vagw.rvo", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RvoDownlinkConsumer {

    private final RvoDownlinkService downlinkService;

    @KafkaListener(
            topics = "${vagw.rvo.downlink-topic:tsp.rvo.downlink}",
            groupId = "${vagw.rvo.downlink-consumer-group:edd-vagw-rvo-downlink}",
            containerFactory = "vagwRvoKafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, byte[]> record, Acknowledgment acknowledgment) {
        try {
            boolean processed = downlinkService.processDownlink(record);
            if (processed) {
                acknowledgment.acknowledge();
            } else {
                log.warn("rvo downlink not reliably processed (offset not committed): "
                                + "topic={}, partition={}, offset={}",
                        record.topic(), record.partition(), record.offset());
            }
        } catch (Exception e) {
            // 不提交 offset，交由 Kafka 重投
            log.error("rvo downlink consume error: topic={}, partition={}, offset={}",
                    record.topic(), record.partition(), record.offset(), e);
        }
    }
}
