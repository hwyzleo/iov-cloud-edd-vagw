package net.hwyz.iov.cloud.edd.vagw.application.rvo.wake;

import com.fasterxml.jackson.databind.ObjectMapper;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.model.dto.RvoWakeRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 唤醒请求解析与校验测试（EDD-VAGW-DSN-CR-021 §19.2.1 / S2 / T021-16 / T021-23）。
 */
@DisplayName("RvoWakeRequestParser 测试")
class RvoWakeRequestParserTest {

    private static final String VIN = "LSGJA52U1NH000001";

    private RvoWakeRequestParser parser;

    @BeforeEach
    void setUp() {
        parser = new RvoWakeRequestParser(new VagwRvoProperties(), new ObjectMapper());
    }

    private RvoWakeRequestParser.Parsed parse(String json) {
        return parser.parse(json.getBytes(StandardCharsets.UTF_8), VIN);
    }

    @Test
    @DisplayName("合法 snake_case + epoch millis 请求（§19.2.1 样例）通过")
    void validRequestAccepted() {
        RvoWakeRequestParser.Parsed parsed = parse("""
                { "wake_request_id": "WAKE01JQ8Z3K4M5N6P7Q8R9S0T1U",
                  "operation_id": "RMT01JQ8Z3K4M5N6P7Q8R9S0T1U",
                  "vin": "LSGJA52U1NH000001", "reason": "REMOTE_OPERATION",
                  "requested_at_ms": 1764576601120, "timeout_seconds": 45 }
                """);

        assertTrue(parsed.ok(), parsed.rejection());
        RvoWakeRequest request = parsed.request();
        assertEquals("WAKE01JQ8Z3K4M5N6P7Q8R9S0T1U", request.wakeRequestId());
        assertEquals("RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", request.operationId());
        assertEquals(VIN, request.vin());
        assertEquals("REMOTE_OPERATION", request.reason());
        assertEquals(1_764_576_601_120L, request.requestedAtMs());
        assertEquals(45, request.timeoutSeconds());
        assertEquals(0, parsed.unknownKeys());
    }

    @Test
    @DisplayName("vin 非 17 位或含非法字符 → 不可解析（S2：不产结果）")
    void vinFormatValidation() {
        assertEquals("vin_invalid_format",
                parse("{\"wake_request_id\":\"WAKE1\",\"operation_id\":\"RMT1\",\"vin\":\"LSGJA52U1NH0000\"}").rejection());
        assertEquals("vin_invalid_format",
                parse("{\"wake_request_id\":\"WAKE1\",\"operation_id\":\"RMT1\",\"vin\":\"LSGJA52U1NH000001X\"}").rejection());
        assertEquals("vin_invalid_format",
                parse("{\"wake_request_id\":\"WAKE1\",\"operation_id\":\"RMT1\",\"vin\":\"LSGJA52U1NH00000I\"}").rejection(),
                "VIN 不允许 I/O/Q");
    }

    @Test
    @DisplayName("vin 大小写/空白归一后等于 Kafka Key 即可（trim + toUpperCase）")
    void vinNormalized() {
        assertTrue(parse("""
                {"wake_request_id":"WAKE1","operation_id":"RMT1","vin":" lsgja52u1nh000001 "}
                """).ok());
    }

    @Test
    @DisplayName("缺 wake_request_id / operation_id / vin → 不可解析（不产结果）")
    void missingRequiredFields() {
        assertEquals("wake_request_id_invalid",
                parse("{\"operation_id\":\"RMT1\",\"vin\":\"" + VIN + "\"}").rejection());
        assertEquals("operation_id_missing",
                parse("{\"wake_request_id\":\"WAKE1\",\"vin\":\"" + VIN + "\"}").rejection());
        assertEquals("vin_missing",
                parse("{\"wake_request_id\":\"WAKE1\",\"operation_id\":\"RMT1\"}").rejection());
    }

    @Test
    @DisplayName("vin ≠ Kafka Key → 不可解析（S2：DLQ 且不产结果）")
    void vinNotEqualToKafkaKey() {
        assertEquals("vin_not_equal_kafka_key",
                parse("{\"wake_request_id\":\"WAKE1\",\"operation_id\":\"RMT1\","
                        + "\"vin\":\"LSGJA52U1NH000009\"}").rejection());
    }

    @Test
    @DisplayName("wake_request_id 非法字符/超长 → 不可解析")
    void wakeRequestIdValidation() {
        assertEquals("wake_request_id_invalid",
                parse("{\"wake_request_id\":\"WAKE 1\",\"operation_id\":\"RMT1\",\"vin\":\"" + VIN + "\"}").rejection());
        String tooLong = "W".repeat(65);
        assertEquals("wake_request_id_invalid",
                parse("{\"wake_request_id\":\"" + tooLong + "\",\"operation_id\":\"RMT1\",\"vin\":\""
                        + VIN + "\"}").rejection());
    }

    @Test
    @DisplayName("JSON 非法 / 非对象 / 空 → 不可解析")
    void invalidJson() {
        assertEquals("json_invalid", parse("{not-json").rejection());
        assertEquals("json_not_object", parse("[1,2,3]").rejection());
        assertEquals("empty_payload", parser.parse(new byte[0], VIN).rejection());
    }

    @Test
    @DisplayName("requested_at_ms 为字符串 / 秒级 / 小数 / ISO-8601 → 不可解析（不静默纠正）")
    void requestedAtMsMustBeEpochMillis() {
        String template = "{\"wake_request_id\":\"WAKE1\",\"operation_id\":\"RMT1\",\"vin\":\"" + VIN
                + "\",\"requested_at_ms\":%s}";
        assertEquals("requested_at_ms_not_epoch_millis",
                parse(template.formatted("\"1764576601120\"")).rejection());
        assertEquals("requested_at_ms_not_epoch_millis",
                parse(template.formatted("1764576601")).rejection(), "10 位秒级必须拒绝");
        assertEquals("requested_at_ms_not_epoch_millis",
                parse(template.formatted("1764576601.120")).rejection());
        assertEquals("requested_at_ms_not_epoch_millis",
                parse(template.formatted("\"2026-11-30T07:50:01.120Z\"")).rejection());
        // 合法 13 位毫秒
        assertTrue(parse(template.formatted("1764576601120")).ok());
        // 可选：完全不出现时取服务端时刻（不做权威时间）
        assertTrue(parse("{\"wake_request_id\":\"WAKE1\",\"operation_id\":\"RMT1\",\"vin\":\""
                + VIN + "\"}").request().requestedAtMs() == null);
    }

    @Test
    @DisplayName("timeout_seconds 越界/非整数 → 不可解析（不得静默放行）")
    void timeoutSecondsValidation() {
        String template = "{\"wake_request_id\":\"WAKE1\",\"operation_id\":\"RMT1\",\"vin\":\"" + VIN
                + "\",\"timeout_seconds\":%s}";
        assertEquals("timeout_seconds_out_of_range", parse(template.formatted("0")).rejection());
        assertEquals("timeout_seconds_out_of_range", parse(template.formatted("301")).rejection());
        assertEquals("timeout_seconds_not_integer", parse(template.formatted("\"45\"")).rejection());
        // 缺省取配置默认值
        assertEquals(45, parse("{\"wake_request_id\":\"WAKE1\",\"operation_id\":\"RMT1\",\"vin\":\""
                + VIN + "\"}").request().timeoutSeconds());
    }

    @Test
    @DisplayName("未知键忽略并计数，不得拒收（前向兼容）")
    void unknownKeysIgnored() {
        RvoWakeRequestParser.Parsed parsed = parse("""
                {"wake_request_id":"WAKE1","operation_id":"RMT1","vin":"LSGJA52U1NH000001",
                 "future_field":"x","nested":{"a":1}}
                """);
        assertTrue(parsed.ok(), parsed.rejection());
        assertEquals(2, parsed.unknownKeys());
    }

    @Test
    @DisplayName("camelCase 线格式视为契约违例：必填 snake_case 键缺失 → 不可解析（T021-23 / R-021-15）")
    void camelCasePayloadRejected() {
        RvoWakeRequestParser.Parsed parsed = parse("""
                {"wakeRequestId":"WAKE1","operationId":"RMT1","vin":"LSGJA52U1NH000001",
                 "requestedAt":"2026-11-30T07:50:01.120Z","timeoutSeconds":45}
                """);
        assertFalse(parsed.ok());
        assertEquals("wake_request_id_invalid", parsed.rejection());
        assertEquals(4, parsed.unknownKeys());
    }

    @Test
    @DisplayName("超过 max-request-bytes → 不可解析")
    void oversizedRequestRejected() {
        String json = "{\"wake_request_id\":\"WAKE1\",\"operation_id\":\"RMT1\",\"vin\":\"" + VIN
                + "\",\"reason\":\"" + "x".repeat(3_000) + "\"}";
        assertEquals("payload_too_large", parse(json).rejection());
    }
}
