package net.hwyz.iov.cloud.edd.vagw.adapter.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoDeliveryProfileGuard;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.VehicleBridgeException;
import net.hwyz.iov.cloud.framework.kafka.topic.KafkaTopicProvisioningStatus;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;
import vagw.v1.Delivery;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * rvo 技术投递事实生产者（EDD-VAGW-DSN-CR-021 §18.8 / §19.4）。
 * <p>
 * 语义 SSOT = PAR-PROTO {@code vagw.v1.Delivery.GatewayDeliveryStatus}（与 FOTA 同一 message），
 * wire 编码 = <b>该 message 的 JSON 编码</b>（唯一消费者为 Java 侧 IOV-TSP，不引入 protoc）。
 * JSON 只是编码，不是第二事实源。
 * </p>
 * <p>
 * 强制约束（SHALL）：
 * <ol>
 *   <li>字段集合与 proto 严格 1:1，禁止增删/改名/改含义——唯一受控例外为 EX-01 {@code gateway_trace_id}；</li>
 *   <li>枚举值按 proto 定义字符串化（如 {@code "OUTCOME_REJECTED"}），禁止数字或自造词；</li>
 *   <li>optional presence 保留：{@code correlation_id} / {@code retry_after_ms} 未设置时省略该键，
 *       禁止填 0 / "" 伪造「存在但为空」；</li>
 *   <li>{@code occurred_at_ms} 为 epoch millis 整数；</li>
 *   <li>vin 属敏感标识：仅协议承载，日志一律脱敏；</li>
 *   <li>JSON 中不得出现 payload / Envelope 原文或任何业务字段。</li>
 * </ol>
 * EX-02：{@code original_message_id} 在 stage=WAKE_GATE / SESSION_RECOVERY 类事实中可缺失——
 * <b>presence 以 {@code hasOriginalMessageId()} 判定</b>，absent 时同时省略 JSON 键与 Kafka Header，
 * 不得以空串冒充 absent；显式空串由 {@link RvoDeliveryProfileGuard} 直接拒绝
 * （EDD-VAGW-DSN-CR-022）。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RvoDeliveryFactProducer {

    /** EX-01 受控例外字段名（非 proto 字段，纯运维追踪；生成失败/未启用时省略该键） */
    public static final String KEY_GATEWAY_TRACE_ID = "gateway_trace_id";

    public static final String KEY_ORIGINAL_MESSAGE_ID = "original_message_id";
    public static final String KEY_CORRELATION_ID = "correlation_id";
    public static final String KEY_VIN = "vin";
    public static final String KEY_STAGE = "stage";
    public static final String KEY_OUTCOME = "outcome";
    public static final String KEY_REASON = "reason";
    public static final String KEY_RETRYABLE = "retryable";
    public static final String KEY_RETRY_AFTER_MS = "retry_after_ms";
    public static final String KEY_OCCURRED_AT_MS = "occurred_at_ms";

    private static final long SEND_TIMEOUT_SECONDS = 3;

    private final KafkaTemplate<String, byte[]> kafkaTemplate;
    private final VagwRvoProperties rvoProperties;
    private final ObjectMapper objectMapper;
    private final ObjectProvider<KafkaTopicProvisioningStatus> provisioningStatusProvider;
    private final RvoDeliveryProfileGuard profileGuard;

    /**
     * 生产投递事实（Key=VIN），自动生成 EX-01 {@code gateway_trace_id}。
     */
    public String produce(Delivery.GatewayDeliveryStatus status, String vin) {
        return produce(status, vin, newGatewayTraceId());
    }

    /**
     * 生产投递事实（Key=VIN）。
     *
     * @param gatewayTraceId EX-01 追踪号；{@code null} 表示不启用/生成失败 → 省略该键（不写空串）
     * @return 技术事实对应的 original_message_id（可能为空，EX-02）
     */
    public String produce(Delivery.GatewayDeliveryStatus status, String vin, String gatewayTraceId) {
        if (status == null) {
            throw new IllegalArgumentException("delivery status must not be null");
        }
        // profile 门禁先于一切副作用：stage／条件 presence／Key 一致性／reason 语义
        profileGuard.validate(status, vin);
        assertProducerTopicsReady();
        byte[] payload = encode(status, gatewayTraceId);
        try {
            MessageBuilder<byte[]> builder = MessageBuilder
                    .withPayload(payload)
                    .setHeader(KafkaHeaders.TOPIC, rvoProperties.getDeliveryTopic())
                    .setHeader(KafkaHeaders.KEY, vin)
                    .setHeader("service", rvoProperties.getService())
                    .setHeader("stage", status.getStage())
                    .setHeader("outcome", status.getOutcome().name())
                    .setHeader("reason", status.getReason())
                    .setHeader("operation_id",
                            status.hasCorrelationId() ? status.getCorrelationId() : "");
            // absent 时不写 Header（Header 空串会被误读为「present 但空」）
            if (status.hasOriginalMessageId()) {
                builder.setHeader("original_message_id", status.getOriginalMessageId());
            }
            Message<byte[]> message = builder.build();
            kafkaTemplate.send(message).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("rvo delivery fact produced: vin={}, stage={}, outcome={}, reason={}, originalMessageId={}, topic={}",
                    LogMask.mask(vin), status.getStage(), status.getOutcome().name(), status.getReason(),
                    status.getOriginalMessageId(), rvoProperties.getDeliveryTopic());
            return status.getOriginalMessageId();
        } catch (Exception e) {
            log.error("rvo delivery fact produce failed: vin={}, stage={}, outcome={}",
                    LogMask.mask(vin), status.getStage(), status.getOutcome().name(), e);
            throw new VehicleBridgeException("Failed to produce rvo delivery fact: "
                    + status.getOriginalMessageId(), e);
        }
    }

    /**
     * 生成 delivery 事实 JSON（严格 1:1 + EX-01/EX-02）。
     *
     * @param gatewayTraceId 为空表示省略 EX-01 键
     */
    public byte[] encode(Delivery.GatewayDeliveryStatus status, String gatewayTraceId) {
        profileGuard.validate(status, status.getVin());
        ObjectNode node = objectMapper.createObjectNode();
        // EX-02：presence 以 hasOriginalMessageId() 判定；absent 即省键（不得写空串）
        if (status.hasOriginalMessageId()) {
            node.put(KEY_ORIGINAL_MESSAGE_ID, status.getOriginalMessageId());
        }
        // optional presence：未设置即省略
        if (status.hasCorrelationId()) {
            node.put(KEY_CORRELATION_ID, status.getCorrelationId());
        }
        node.put(KEY_VIN, status.getVin());
        node.put(KEY_STAGE, status.getStage());
        node.put(KEY_OUTCOME, status.getOutcome().name());
        // reason 仅 REJECTED 必填；ACCEPTED / UNKNOWN 省略（profileGuard 已保证）
        if (status.getOutcome() == Delivery.Outcome.OUTCOME_REJECTED) {
            node.put(KEY_REASON, status.getReason());
        }
        node.put(KEY_RETRYABLE, status.getRetryable());
        if (status.hasRetryAfterMs()) {
            node.put(KEY_RETRY_AFTER_MS, status.getRetryAfterMs());
        }
        node.put(KEY_OCCURRED_AT_MS, status.getOccurredAtMs());
        // EX-01：唯一受控例外，纯运维追踪；缺失/生成失败即省略
        if (gatewayTraceId != null && !gatewayTraceId.isBlank()) {
            node.put(KEY_GATEWAY_TRACE_ID, gatewayTraceId);
        }
        try {
            return objectMapper.writeValueAsBytes(node);
        } catch (Exception e) {
            throw new VehicleBridgeException("Failed to encode rvo delivery fact", e);
        }
    }

    /** EX-01 生成：失败时返回 null（省略该键，绝不影响事实内容） */
    static String newGatewayTraceId() {
        try {
            return "gw-" + UUID.randomUUID().toString().replace("-", "")
                    .substring(0, 8).toLowerCase(Locale.ROOT);
        } catch (Exception e) {
            log.warn("rvo gateway_trace_id generation failed, EX-01 omitted: {}", e.getMessage());
            return null;
        }
    }

    /** 便于测试与跨端联调：JSON bytes → UTF-8 字符串 */
    public static String asText(byte[] json) {
        return new String(json, StandardCharsets.UTF_8);
    }

    private void assertProducerTopicsReady() {
        KafkaTopicProvisioningStatus status = provisioningStatusProvider.getIfAvailable();
        if (status != null && status.state() == KafkaTopicProvisioningStatus.State.NOT_READY) {
            throw new VehicleBridgeException(
                    "Kafka producer topic(s) not ready, missing: " + status.missingTopics());
        }
    }
}
