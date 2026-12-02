package net.hwyz.iov.cloud.edd.vagw.adapter.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeResult;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.messaging.Message;

import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 唤醒结果生产者测试（EDD-VAGW-DSN-CR-021 §19.2.2 / T021-08 / T021-23）。
 * <p>
 * 验证：八键 snake_case 白名单；禁 session_restored / merged / errorCode；occurred_at_ms 为整数毫秒；
 * accepted=true 时省略 reject_reason；detail_reason 未设置时省略；生产到 vagw.rvo.wake，Key=VIN。
 * </p>
 */
@ExtendWith(MockitoExtension.class)
class RvoWakeResultProducerTest {

    private static final String VIN = "LSGJA52U1NH000001";

    @Mock
    private KafkaTemplate<String, byte[]> kafkaTemplate;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private VagwRvoProperties properties;
    private RvoWakeResultProducer producer;

    @BeforeEach
    void setUp() {
        properties = new VagwRvoProperties();
        producer = new RvoWakeResultProducer(kafkaTemplate, properties, objectMapper);
    }

    private JsonNode decode(RvoWakeResult result) {
        try {
            return objectMapper.readTree(producer.encode(result));
        } catch (Exception e) {
            fail("wake result must be valid JSON", e);
            return null;
        }
    }

    private Set<String> keysOf(JsonNode node) {
        Set<String> keys = new LinkedHashSet<>();
        Iterator<String> it = node.fieldNames();
        while (it.hasNext()) {
            keys.add(it.next());
        }
        return keys;
    }

    @Test
    @DisplayName("拒绝结论：八键 snake_case，occurred_at_ms 为整数毫秒")
    void rejectedResultContract() {
        JsonNode node = decode(new RvoWakeResult("WAKE01JQ8Z3K4M5N6P7Q8R9S0T1U",
                "RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", VIN, false, "NONE",
                "CHANNEL_NOT_CONFIGURED", "WAKE_DISABLED", 1_764_576_601_120L));

        assertEquals(Set.of("wake_request_id", "operation_id", "vin", "accepted", "channel",
                "reject_reason", "detail_reason", "occurred_at_ms"), keysOf(node));
        assertEquals("WAKE01JQ8Z3K4M5N6P7Q8R9S0T1U", node.get("wake_request_id").asText());
        assertEquals("RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", node.get("operation_id").asText());
        assertEquals(VIN, node.get("vin").asText());
        assertFalse(node.get("accepted").asBoolean());
        assertEquals("NONE", node.get("channel").asText());
        assertEquals("CHANNEL_NOT_CONFIGURED", node.get("reject_reason").asText());
        assertEquals("WAKE_DISABLED", node.get("detail_reason").asText());
        assertTrue(node.get("occurred_at_ms").isIntegralNumber());
        assertEquals(1_764_576_601_120L, node.get("occurred_at_ms").asLong());
    }

    @Test
    @DisplayName("禁止键：无 session_restored / merged / errorCode / 业务字段（§19.2.2）")
    void forbiddenKeysAbsent() {
        JsonNode node = decode(new RvoWakeResult("WAKE1", "RMT1", VIN, false, "NONE",
                "RATE_LIMITED", null, 1L));

        for (String forbidden : new String[]{"session_restored", "sessionRestored", "merged", "errorCode",
                "error_code", "outcome", "state", "result", "reason_code", "reasonCode", "acceptedAt",
                "wakeRequestId", "operationId", "rejectReason", "detailReason", "occurredAt"}) {
            assertFalse(node.has(forbidden), "禁止出现键: " + forbidden);
        }
    }

    @Test
    @DisplayName("accepted=true：省略 reject_reason；detail_reason 未设置时省略（不写空串）")
    void acceptedResultOmitsRejectReason() {
        JsonNode node = decode(new RvoWakeResult("WAKE1", "RMT1", VIN, true, "STUB", null, null, 1_764_576_601_120L));

        assertEquals(Set.of("wake_request_id", "operation_id", "vin", "accepted", "channel", "occurred_at_ms"),
                keysOf(node));
        assertTrue(node.get("accepted").asBoolean());
        assertEquals("STUB", node.get("channel").asText());
        assertFalse(node.has("reject_reason"));
        assertFalse(node.has("detail_reason"));
    }

    @Test
    @DisplayName("生产到 vagw.rvo.wake，Key=VIN，headers 仅作检索")
    void produceToWakeResultTopic() {
        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("vagw.rvo.wake", 0), 0L, 3, 0L, 0, 0);
        SendResult<String, byte[]> sendResult = new SendResult<>(
                new ProducerRecord<>("vagw.rvo.wake", VIN, new byte[]{1}), metadata);
        when(kafkaTemplate.send(any(Message.class))).thenReturn(CompletableFuture.completedFuture(sendResult));

        producer.produce(new RvoWakeResult("WAKE1", "RMT1", VIN, false, "NONE",
                "CHANNEL_NOT_CONFIGURED", "WAKE_DISABLED", 1_764_576_601_120L));

        verify(kafkaTemplate).send(ArgumentMatchers.<Message<byte[]>>argThat(message ->
                "vagw.rvo.wake".equals(message.getHeaders().get(KafkaHeaders.TOPIC))
                        && VIN.equals(message.getHeaders().get(KafkaHeaders.KEY))
                        && "vehicle.rvo".equals(message.getHeaders().get("service"))
                        && "WAKE1".equals(message.getHeaders().get("wake_request_id"))
                        && "RMT1".equals(message.getHeaders().get("operation_id"))
                        && "false".equals(message.getHeaders().get("accepted"))
                        && "CHANNEL_NOT_CONFIGURED".equals(message.getHeaders().get("reject_reason"))));
    }
}
