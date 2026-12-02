package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeRequest;
import org.springframework.stereotype.Component;

import java.util.Iterator;
import java.util.regex.Pattern;

/**
 * 唤醒请求解析与校验（EDD-VAGW-DSN-CR-021 §19.2.1 / S2 / T021-16 / T021-23）。
 * <p>
 * 校验规则（不可解析即「不产结果 + vagw.rvo.dlq.up」）：
 * <ul>
 *   <li>{@code wake_request_id}：必填，1..64，[A-Za-z0-9_.:-]；</li>
 *   <li>{@code operation_id}：必填非空；</li>
 *   <li>{@code vin}：必填，trim + toUpperCase 后必须等于 Kafka Key（不一致 → 不可解析）；</li>
 *   <li>{@code requested_at_ms}：可选；若出现必须是 13 位毫秒整数语义——字符串 / 10 位秒级 /
 *       小数秒 / ISO-8601 一律判不可解析，<b>不做静默纠正</b>；</li>
 *   <li>{@code timeout_seconds}：可选，1..300；越界即不可解析（不得静默放行）；</li>
 *   <li>未知键：忽略并计数（前向兼容），<b>不得拒收</b>。</li>
 * </ul>
 * 命名门禁（T021-23）：camelCase 键名会被当作未知键忽略，导致必填 snake_case 键缺失 → 不可解析，
 * 从而在联调首轮暴露线格式不一致（R-021-15）。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RvoWakeRequestParser {

    private static final Pattern WAKE_REQUEST_ID = Pattern.compile("^[A-Za-z0-9_.:-]{1,64}$");
    /** §19.2.1：vin trim + 大写后必须为 17 位 VIN（排除 I/O/Q），不做静默纠正 */
    private static final Pattern VIN = Pattern.compile("^[A-HJ-NPR-Z0-9]{17}$");
    private static final long MIN_EPOCH_MILLIS = 1_000_000_000_000L;

    private final VagwRvoProperties rvoProperties;
    private final ObjectMapper objectMapper;

    /**
     * 解析结果：成功时 {@code request != null}；失败时 {@code rejection != null}（仅用于 DLQ header 与日志）。
     */
    public record Parsed(RvoWakeRequest request, String rejection, int unknownKeys) {
        public boolean ok() {
            return request != null;
        }
    }

    /**
     * 解析并校验唤醒请求。
     *
     * @param payload 原始 JSON bytes
     * @param kafkaKey Kafka Key（约定为 VIN）
     */
    public Parsed parse(byte[] payload, String kafkaKey) {
        if (payload == null || payload.length == 0) {
            return fail("empty_payload");
        }
        if (payload.length > rvoProperties.getWake().getMaxRequestBytes()) {
            return fail("payload_too_large");
        }
        JsonNode node;
        try {
            node = objectMapper.readTree(payload);
        } catch (Exception e) {
            return fail("json_invalid");
        }
        if (node == null || !node.isObject()) {
            return fail("json_not_object");
        }

        int unknown = 0;
        Iterator<String> names = node.fieldNames();
        while (names.hasNext()) {
            if (!KNOWN_KEYS.contains(names.next())) {
                unknown++;
            }
        }

        String wakeRequestId = text(node, "wake_request_id");
        if (wakeRequestId == null || !WAKE_REQUEST_ID.matcher(wakeRequestId).matches()) {
            return new Parsed(null, "wake_request_id_invalid", unknown);
        }
        String operationId = text(node, "operation_id");
        if (operationId == null) {
            return new Parsed(null, "operation_id_missing", unknown);
        }
        String vin = normalizeVin(text(node, "vin"));
        if (vin == null) {
            return new Parsed(null, "vin_missing", unknown);
        }
        if (!VIN.matcher(vin).matches()) {
            // 长度/字符集非法一律不可解析（S2：不产结果 + DLQ），不得带着非法 VIN 派发通道
            return new Parsed(null, "vin_invalid_format", unknown);
        }
        if (kafkaKey == null || kafkaKey.isBlank() || !vin.equals(normalizeVin(kafkaKey))) {
            // SHALL 等于 Kafka Key，不一致 → DLQ（不产结果）
            return new Parsed(null, "vin_not_equal_kafka_key", unknown);
        }

        Long requestedAtMs = null;
        JsonNode requestedAtNode = node.get("requested_at_ms");
        if (requestedAtNode != null && !requestedAtNode.isNull()) {
            if (!requestedAtNode.isIntegralNumber() || requestedAtNode.asLong() < MIN_EPOCH_MILLIS) {
                // 字符串 / 10 位秒级 / 小数秒 / ISO-8601 → 不可解析，不静默纠正
                return new Parsed(null, "requested_at_ms_not_epoch_millis", unknown);
            }
            requestedAtMs = requestedAtNode.asLong();
        }

        int timeoutSeconds = rvoProperties.getWake().getDefaultTimeoutSeconds();
        JsonNode timeoutNode = node.get("timeout_seconds");
        if (timeoutNode != null && !timeoutNode.isNull()) {
            if (!timeoutNode.isIntegralNumber()) {
                return new Parsed(null, "timeout_seconds_not_integer", unknown);
            }
            timeoutSeconds = timeoutNode.asInt();
            if (timeoutSeconds < 1 || timeoutSeconds > 300) {
                return new Parsed(null, "timeout_seconds_out_of_range", unknown);
            }
        }

        String reason = text(node, "reason");
        RvoWakeRequest request = new RvoWakeRequest(wakeRequestId, operationId, vin, reason,
                requestedAtMs, timeoutSeconds);
        if (unknown > 0) {
            // 前向兼容：未知键只计数，不拒收
            log.info("rvo wake request contains unknown keys (ignored, forward compatible): count={}", unknown);
        }
        return new Parsed(request, null, unknown);
    }

    private static Parsed fail(String reason) {
        return new Parsed(null, reason, 0);
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull() || !value.isTextual()) {
            return null;
        }
        String text = value.asText().trim();
        return text.isEmpty() ? null : text;
    }

    private static String normalizeVin(String vin) {
        if (vin == null) {
            return null;
        }
        String normalized = vin.trim().toUpperCase(java.util.Locale.ROOT);
        return normalized.isEmpty() ? null : normalized;
    }

    /** §19.2.1 允许的键（其余按未知键忽略并计数） */
    private static final java.util.Set<String> KNOWN_KEYS = java.util.Set.of(
            "wake_request_id", "operation_id", "vin", "reason", "requested_at_ms", "timeout_seconds");
}
