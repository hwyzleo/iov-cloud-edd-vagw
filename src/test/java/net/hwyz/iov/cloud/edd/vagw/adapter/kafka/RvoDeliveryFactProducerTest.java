package net.hwyz.iov.cloud.edd.vagw.adapter.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.hwyz.iov.cloud.edd.vagw.application.DeliveryReason;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoDeliveryFactFactory;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoDeliveryFacts;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoDeliveryProfileGuard;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.framework.kafka.topic.KafkaTopicProvisioningStatus;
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
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.messaging.Message;
import vagw.v1.Delivery;

import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * rvo 技术投递事实生产者测试（EDD-VAGW-DSN-CR-021 §18.8 / §17.1.2 / T021-18 / T021-22）。
 * <p>
 * 验证：JSON 与 proto 9 字段严格 1:1 + EX-01；optional presence 省略（不写 0/""）；
 * EX-01 缺失容忍（省略键）；EX-02（stage=WAKE_GATE/SESSION_RECOVERY 省略 original_message_id
 * 及其 Header）；EDD-VAGW-DSN-CR-022：显式空串／按 profile 越界的 stage／vin≠Key 都在生产前拒绝。
 * 枚举字符串化；occurred_at_ms 为整数毫秒；禁止额外键。
 * </p>
 */
@ExtendWith(MockitoExtension.class)
class RvoDeliveryFactProducerTest {

    private static final String VIN = "LSGJA52U1NH000001";

    @Mock
    private KafkaTemplate<String, byte[]> kafkaTemplate;
    @Mock
    private ObjectProvider<KafkaTopicProvisioningStatus> statusProvider;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private VagwRvoProperties properties;
    private RvoDeliveryFactProducer producer;

    @BeforeEach
    void setUp() {
        properties = new VagwRvoProperties();
        producer = new RvoDeliveryFactProducer(kafkaTemplate, properties, objectMapper, statusProvider,
                new RvoDeliveryProfileGuard());
    }

    private JsonNode encode(Delivery.GatewayDeliveryStatus status, String traceId) {
        try {
            return objectMapper.readTree(producer.encode(status, traceId));
        } catch (Exception e) {
            fail("delivery fact must be valid JSON", e);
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
    @DisplayName("REJECTED / 离线：JSON 字段与 proto 1:1（含 EX-01），枚举字符串化")
    void rejectedFactJsonContract() {
        Delivery.GatewayDeliveryStatus status = RvoDeliveryFactFactory.rejected(
                "MSG01JQ8Z3K4M5N6P7Q8R9S0T1U", "RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", VIN,
                RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, DeliveryReason.VEHICLE_OFFLINE, 1_764_576_781_120L);

        JsonNode node = encode(status, "gw-7f3c9a");

        assertEquals(Set.of("original_message_id", "correlation_id", "vin", "stage", "outcome", "reason",
                "retryable", "retry_after_ms", "occurred_at_ms", "gateway_trace_id"), keysOf(node));
        assertEquals("MSG01JQ8Z3K4M5N6P7Q8R9S0T1U", node.get("original_message_id").asText());
        assertEquals("RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", node.get("correlation_id").asText());
        assertEquals(VIN, node.get("vin").asText());
        assertEquals("DOWNLINK_RECEIVED", node.get("stage").asText());
        assertEquals("OUTCOME_REJECTED", node.get("outcome").asText());
        assertEquals("VEHICLE_OFFLINE", node.get("reason").asText());
        assertTrue(node.get("retryable").asBoolean());
        assertEquals(300_000L, node.get("retry_after_ms").asLong());
        assertEquals(1_764_576_781_120L, node.get("occurred_at_ms").asLong());
        assertTrue(node.get("occurred_at_ms").isIntegralNumber());
        assertEquals("gw-7f3c9a", node.get("gateway_trace_id").asText());
        // TSP 派生视图：OFFLINE（严禁并入 UNKNOWN）
        assertEquals(RvoDeliveryFacts.TechnicalStatus.OFFLINE,
                RvoDeliveryFacts.technicalStatusOf(status.getOutcome(), status.getReason()));
    }

    @Test
    @DisplayName("UNKNOWN：reason 与 retry_after_ms 省略（presence 保留，不写空串/0）")
    void unknownFactOmitsReasonAndRetryAfter() {
        Delivery.GatewayDeliveryStatus status = RvoDeliveryFactFactory.unknown(
                "MSG01JQ8Z3K4M5N6P7Q8R9S0T1U", null, VIN,
                RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, 1_764_576_781_120L);

        JsonNode node = encode(status, null);

        assertEquals(Set.of("original_message_id", "vin", "stage", "outcome", "retryable", "occurred_at_ms"),
                keysOf(node));
        assertEquals("OUTCOME_UNKNOWN", node.get("outcome").asText());
        assertFalse(node.get("retryable").asBoolean());
        assertFalse(node.has("reason"));
        assertFalse(node.has("correlation_id"));
        assertFalse(node.has("retry_after_ms"));
        assertFalse(node.has("gateway_trace_id"), "EX-01 缺失时省略该键（不写空串）");
        assertEquals(RvoDeliveryFacts.TechnicalStatus.UNKNOWN,
                RvoDeliveryFacts.technicalStatusOf(status.getOutcome(), null));
    }

    @Test
    @DisplayName("ACCEPTED：reason 省略，仅技术接管")
    void acceptedFactOmitsReason() {
        Delivery.GatewayDeliveryStatus status = RvoDeliveryFactFactory.accepted(
                "MSG01JQ8Z3K4M5N6P7Q8R9S0T1U", "RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", VIN,
                RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, 1_764_576_781_120L);

        JsonNode node = encode(status, "gw-00000001");

        assertEquals("OUTCOME_ACCEPTED", node.get("outcome").asText());
        assertFalse(node.has("reason"));
        assertFalse(node.has("retry_after_ms"));
        assertEquals(RvoDeliveryFacts.TechnicalStatus.ACCEPTED,
                RvoDeliveryFacts.technicalStatusOf(status.getOutcome(), null));
    }

    @Test
    @DisplayName("EX-02：stage=WAKE_GATE / SESSION_RECOVERY 省略 original_message_id（不写空串/占位）")
    void wakeGateAndSessionRecoveryOmitOriginalMessageId() {
        Delivery.GatewayDeliveryStatus wakeGate = RvoDeliveryFactFactory.rejected(
                null, "RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", VIN, RvoDeliveryFacts.STAGE_WAKE_GATE,
                DeliveryReason.WAKE_NOT_SUPPORTED, 1_764_576_781_120L);
        JsonNode wakeGateNode = encode(wakeGate, "gw-abcdef01");
        assertFalse(wakeGateNode.has("original_message_id"));
        assertFalse(wakeGateNode.get("original_message_id") != null
                && wakeGateNode.get("original_message_id").asText().isEmpty());
        assertEquals("WAKE_GATE", wakeGateNode.get("stage").asText());
        assertEquals("WAKE_NOT_SUPPORTED", wakeGateNode.get("reason").asText());
        assertEquals("RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", wakeGateNode.get("correlation_id").asText());
        assertEquals(RvoDeliveryFacts.TechnicalStatus.REJECTED,
                RvoDeliveryFacts.technicalStatusOf(wakeGate.getOutcome(), wakeGate.getReason()));

        Delivery.GatewayDeliveryStatus sessionRecovery = RvoDeliveryFactFactory.rejected(
                null, "RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", VIN, RvoDeliveryFacts.STAGE_SESSION_RECOVERY,
                DeliveryReason.SESSION_RECOVERY_TIMEOUT, 1_764_576_781_120L);
        JsonNode sessionNode = encode(sessionRecovery, null);
        assertFalse(sessionNode.has("original_message_id"));
        assertEquals("SESSION_RECOVERY", sessionNode.get("stage").asText());
        assertEquals("SESSION_RECOVERY_TIMEOUT", sessionNode.get("reason").asText());
        assertTrue(sessionNode.get("retryable").asBoolean());
        assertEquals(30_000L, sessionNode.get("retry_after_ms").asLong());
    }

    @Test
    @DisplayName("禁止字段：不得出现 payload/Envelope 原文、业务字段、technicalStatus")
    void forbiddenKeysAbsent() {
        Delivery.GatewayDeliveryStatus status = RvoDeliveryFactFactory.rejected(
                "MSG01JQ8Z3K4M5N6P7Q8R9S0T1U", null, VIN, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED,
                DeliveryReason.DEVICE_MISMATCH, 1_764_576_781_120L);

        JsonNode node = encode(status, "gw-00000002");

        for (String forbidden : new String[]{"payload", "envelope", "technicalStatus", "technical_status",
                "messageId", "requestId", "reasonCode", "operationType", "targets", "outcome_business"}) {
            assertFalse(node.has(forbidden), "不得出现字段: " + forbidden);
        }
        assertEquals(Set.of("original_message_id", "vin", "stage", "outcome", "reason", "retryable",
                "occurred_at_ms", "gateway_trace_id"), keysOf(node));
    }

    @Test
    @DisplayName("OUTCOME_UNSPECIFIED 禁止外发；REJECTED 无 reason 直接失败")
    void invalidOutcomeAndMissingReasonRejected() {
        Delivery.GatewayDeliveryStatus unspecified = Delivery.GatewayDeliveryStatus.newBuilder()
                .setOriginalMessageId("MSG01").setVin(VIN).setStage("DOWNLINK_RECEIVED")
                .setOccurredAtMs(1L).build();
        assertThrows(IllegalArgumentException.class, () -> producer.produce(unspecified, VIN));

        Delivery.GatewayDeliveryStatus noReason = Delivery.GatewayDeliveryStatus.newBuilder()
                .setOriginalMessageId("MSG01").setVin(VIN).setStage("DOWNLINK_RECEIVED")
                .setOutcome(Delivery.Outcome.OUTCOME_REJECTED).setRetryable(false)
                .setOccurredAtMs(1L).build();
        assertThrows(IllegalArgumentException.class, () -> producer.encode(noReason, null));
    }

    @Test
    @DisplayName("生产到 vagw.rvo.delivery，Key=VIN，headers 仅作检索")
    void produceToRvoDeliveryTopic() {
        when(statusProvider.getIfAvailable()).thenReturn(null);
        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("vagw.rvo.delivery", 0), 0L, 7, 0L, 0, 0);
        SendResult<String, byte[]> result = new SendResult<>(
                new ProducerRecord<>("vagw.rvo.delivery", VIN, new byte[]{1}), metadata);
        when(kafkaTemplate.send(any(Message.class))).thenReturn(CompletableFuture.completedFuture(result));

        Delivery.GatewayDeliveryStatus status = RvoDeliveryFactFactory.rejected(
                "MSG01JQ8Z3K4M5N6P7Q8R9S0T1U", "RMT01", VIN, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED,
                DeliveryReason.VEHICLE_OFFLINE, 1_764_576_781_120L);

        String messageId = producer.produce(status, VIN, "gw-00000003");

        assertEquals("MSG01JQ8Z3K4M5N6P7Q8R9S0T1U", messageId);
        verify(kafkaTemplate).send(ArgumentMatchers.<Message<byte[]>>argThat(message ->
                "vagw.rvo.delivery".equals(message.getHeaders().get(KafkaHeaders.TOPIC))
                        && VIN.equals(message.getHeaders().get(KafkaHeaders.KEY))
                        && "vehicle.rvo".equals(message.getHeaders().get("service"))
                        && "DOWNLINK_RECEIVED".equals(message.getHeaders().get("stage"))
                        && "OUTCOME_REJECTED".equals(message.getHeaders().get("outcome"))
                        && "VEHICLE_OFFLINE".equals(message.getHeaders().get("reason"))
                        && "MSG01JQ8Z3K4M5N6P7Q8R9S0T1U".equals(message.getHeaders().get("original_message_id"))
                        && "RMT01".equals(message.getHeaders().get("operation_id"))));
    }

    @Test
    @DisplayName("Provisioning NOT_READY 时不静默发送")
    void producerGateBlocksWhenNotReady() {
        KafkaTopicProvisioningStatus notReady = org.mockito.Mockito.mock(KafkaTopicProvisioningStatus.class);
        when(notReady.state()).thenReturn(KafkaTopicProvisioningStatus.State.NOT_READY);
        when(notReady.missingTopics()).thenReturn(Set.of("vagw.rvo.delivery"));
        when(statusProvider.getIfAvailable()).thenReturn(notReady);

        Delivery.GatewayDeliveryStatus status = RvoDeliveryFactFactory.accepted(
                "MSG01", null, VIN, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, 1L);
        assertThrows(RuntimeException.class, () -> producer.produce(status, VIN, "gw-1"));
    }

    @Test
    @DisplayName("CR-022：absent original_message_id 同时省略 JSON 键与 Kafka Header")
    void absentOriginalMessageIdOmitsHeaderAndKey() {
        when(statusProvider.getIfAvailable()).thenReturn(null);
        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("vagw.rvo.delivery", 0), 0L, 7, 0L, 0, 0);
        SendResult<String, byte[]> result = new SendResult<>(
                new ProducerRecord<>("vagw.rvo.delivery", VIN, new byte[]{1}), metadata);
        when(kafkaTemplate.send(any(Message.class))).thenReturn(CompletableFuture.completedFuture(result));

        Delivery.GatewayDeliveryStatus status = RvoDeliveryFactFactory.rejected(
                null, "RMT01", VIN, RvoDeliveryFacts.STAGE_SESSION_RECOVERY,
                DeliveryReason.SESSION_RECOVERY_TIMEOUT, 1_764_576_781_120L);

        producer.produce(status, VIN, "gw-00000004");

        verify(kafkaTemplate).send(ArgumentMatchers.<Message<byte[]>>argThat(message ->
                message.getHeaders().get("original_message_id") == null
                        && "SESSION_RECOVERY".equals(message.getHeaders().get("stage"))));
    }

    @Test
    @DisplayName("CR-022：DOWNLINK_RECEIVED 缺 ID／显式空 ID 均在写入 Kafka 前拒绝")
    void downlinkReceivedRequiresPresentNonEmptyId() {
        Delivery.GatewayDeliveryStatus missingId = Delivery.GatewayDeliveryStatus.newBuilder()
                .setVin(VIN).setStage(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED)
                .setOutcome(Delivery.Outcome.OUTCOME_ACCEPTED).setRetryable(false)
                .setOccurredAtMs(1L).build();
        assertThrows(IllegalArgumentException.class, () -> producer.produce(missingId, VIN, "gw-1"));

        Delivery.GatewayDeliveryStatus emptyId = Delivery.GatewayDeliveryStatus.newBuilder()
                .setVin(VIN).setStage(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED)
                .setOriginalMessageId("").setOutcome(Delivery.Outcome.OUTCOME_ACCEPTED)
                .setRetryable(false).setOccurredAtMs(1L).build();
        assertThrows(IllegalArgumentException.class, () -> producer.produce(emptyId, VIN, "gw-1"));
        assertThrows(IllegalArgumentException.class, () -> producer.encode(emptyId, null));
    }

    @Test
    @DisplayName("CR-022：RVO 不得生产 FOTA-only stage（MQTT_PUBLISHED）")
    void fotaOnlyStageRejected() {
        Delivery.GatewayDeliveryStatus status = Delivery.GatewayDeliveryStatus.newBuilder()
                .setVin(VIN).setStage("MQTT_PUBLISHED").setOriginalMessageId("MSG01")
                .setOutcome(Delivery.Outcome.OUTCOME_ACCEPTED).setRetryable(false)
                .setOccurredAtMs(1L).build();
        assertThrows(IllegalArgumentException.class, () -> producer.produce(status, VIN, "gw-1"));
    }

    @Test
    @DisplayName("CR-022：vin 必须等于 Kafka Key")
    void vinMustEqualKafkaKey() {
        Delivery.GatewayDeliveryStatus status = RvoDeliveryFactFactory.accepted(
                "MSG01", null, VIN, RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, 1L);
        assertThrows(IllegalArgumentException.class,
                () -> producer.produce(status, "LSGJA52U1NH000002", "gw-1"));
    }
}
