package net.hwyz.iov.cloud.edd.vagw.adapter.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.VehicleBridgeException;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeResult;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * 唤醒结果生产者（EDD-VAGW-DSN-CR-021 §19.2.2 / S1）。
 * <p>
 * 生产 {@code vagw.rvo.wake}（Key=VIN，UTF-8 JSON），字段严格限于八键：
 * {@code wake_request_id / operation_id / vin / accepted / channel / reject_reason? /
 * detail_reason? / occurred_at_ms}。显式字段映射（禁止沿用 HTTP DTO 的 camelCase 注解），
 * {@code reject_reason} 用枚举名直出，{@code detail_reason} 未设置时省略该键（不写空串），
 * {@code accepted=true} 时省略 {@code reject_reason}。
 * </p>
 * <p>
 * 禁止键：{@code errorCode/804xxx}、{@code merged}、{@code session_restored}、任何业务字段。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RvoWakeResultProducer {

    public static final String KEY_WAKE_REQUEST_ID = "wake_request_id";
    public static final String KEY_OPERATION_ID = "operation_id";
    public static final String KEY_VIN = "vin";
    public static final String KEY_ACCEPTED = "accepted";
    public static final String KEY_CHANNEL = "channel";
    public static final String KEY_REJECT_REASON = "reject_reason";
    public static final String KEY_DETAIL_REASON = "detail_reason";
    public static final String KEY_OCCURRED_AT_MS = "occurred_at_ms";

    private final KafkaTemplate<String, byte[]> kafkaTemplate;
    private final VagwRvoProperties properties;
    private final ObjectMapper objectMapper;

    /**
     * 生产唤醒结果（Key=VIN）。
     *
     * @throws VehicleBridgeException 生产失败（调用方重试后写 DLQ）
     */
    public void produce(RvoWakeResult result) {
        try {
            byte[] payload = encode(result);
            Message<byte[]> message = MessageBuilder
                    .withPayload(payload)
                    .setHeader(KafkaHeaders.TOPIC, properties.getWake().getResultTopic())
                    .setHeader(KafkaHeaders.KEY, result.vin())
                    .setHeader("service", properties.getService())
                    .setHeader(KEY_WAKE_REQUEST_ID, result.wakeRequestId())
                    .setHeader(KEY_OPERATION_ID, result.operationId())
                    .setHeader(KEY_ACCEPTED, String.valueOf(result.accepted()))
                    .setHeader(KEY_REJECT_REASON,
                            result.rejectReason() == null ? "" : result.rejectReason())
                    .build();
            kafkaTemplate.send(message)
                    .get(properties.getWake().getResultProduceTimeoutMs(), TimeUnit.MILLISECONDS);
            log.info("rvo wake result produced: vin={}, wakeRequestId={}, accepted={}, channel={}, rejectReason={}",
                    LogMask.mask(result.vin()), result.wakeRequestId(), result.accepted(),
                    result.channel(), result.rejectReason());
        } catch (Exception e) {
            log.error("rvo wake result produce failed: vin={}, wakeRequestId={}",
                    LogMask.mask(result.vin()), result.wakeRequestId(), e);
            throw new VehicleBridgeException("Failed to produce rvo wake result: "
                    + result.wakeRequestId(), e);
        }
    }

    /** 生成结果 JSON（显式字段映射，snake_case + epoch millis） */
    public byte[] encode(RvoWakeResult result) {
        ObjectNode node = objectMapper.createObjectNode();
        node.put(KEY_WAKE_REQUEST_ID, result.wakeRequestId());
        node.put(KEY_OPERATION_ID, result.operationId());
        node.put(KEY_VIN, result.vin());
        node.put(KEY_ACCEPTED, result.accepted());
        node.put(KEY_CHANNEL, result.channel());
        if (!result.accepted() && result.rejectReason() != null && !result.rejectReason().isBlank()) {
            node.put(KEY_REJECT_REASON, result.rejectReason());
        }
        if (result.detailReason() != null && !result.detailReason().isBlank()) {
            node.put(KEY_DETAIL_REASON, result.detailReason());
        }
        node.put(KEY_OCCURRED_AT_MS, result.occurredAtMs());
        try {
            return objectMapper.writeValueAsBytes(node);
        } catch (Exception e) {
            throw new VehicleBridgeException("Failed to encode rvo wake result", e);
        }
    }
}
