package net.hwyz.iov.cloud.edd.vagw.application.rvo.session;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.model.deviceonline.AdmissionSessionContext;
import net.hwyz.iov.cloud.edd.vagw.model.dto.MqttEventRequest;
import net.hwyz.iov.cloud.edd.vagw.model.dto.SessionRecoveryFact;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Locale;

/**
 * 会话恢复事实工厂（EDD-VAGW-DSN-CR-021 §4.9 / §19.3）。
 * <p>
 * {@code event_id = sha256(brokerNode|sessionId|normalizedHsmUid|connectionGeneration|SESSION_RECOVERED)}；
 * 与 DEVICE_ONLINE 一致使用 {@code "|"} 分隔以避免拼接歧义，重试不变、重连换 generation 即换 id。
 * </p>
 * <p>
 * 时间：优先 EMQX connected 时间（与 VAGW 接收时间偏差 ≤5 分钟），否则回退 VAGW 接收时间并记
 * {@code time_source=VAGW_RECEIVED}；不得以本地时钟补造 EMQX 时间。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SessionRecoveryFactFactory {

    /** EMQX connected 时间与 VAGW 接收时间允许的最大偏差（与 DEVICE_ONLINE 口径一致） */
    private static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);
    private static final String EVENT_SALT = SessionRecoveryFact.TYPE;

    public static final String KEY_EVENT_ID = "event_id";
    public static final String KEY_EVENT_TYPE = "event_type";
    public static final String KEY_HSM_UID = "hsm_uid";
    public static final String KEY_VIN = "vin";
    public static final String KEY_SESSION_ID = "session_id";
    public static final String KEY_CONNECTION_GENERATION = "connection_generation";
    public static final String KEY_OCCURRED_AT_MS = "occurred_at_ms";
    public static final String KEY_TIME_SOURCE = "time_source";
    public static final String KEY_WAKE_REQUEST_ID = "wake_request_id";

    private final ObjectMapper objectMapper;

    /**
     * 构造事实。
     *
     * @param context       本次可信 connected 对应的准入快照
     * @param request       EMQX 事件请求（提供 sessionId / node / ts）
     * @param wakeRequestId 未结唤醒登记的 {@code wake_request_id}；{@code null} 表示 publish-always 场景
     * @param receivedAt    VAGW 接收时刻
     */
    public SessionRecoveryFact create(AdmissionSessionContext context, MqttEventRequest request,
                                      String wakeRequestId, Instant receivedAt) {
        String hsmUid = normalize(context.hsmUid());
        String sessionId = firstNonBlank(request.getSessionId(), request.getClientId());
        String brokerNode = firstNonBlank(request.getNode(), "unknown");
        String eventId = eventId(brokerNode, sessionId, hsmUid, context.connectionGeneration());

        Instant occurredAt = receivedAt;
        String timeSource = SessionRecoveryFact.TIME_SOURCE_VAGW_RECEIVED;
        Long ts = request.getTimestamp();
        if (ts != null) {
            Instant emqx = Instant.ofEpochMilli(ts);
            if (!emqx.isBefore(receivedAt.minus(MAX_CLOCK_SKEW)) && !emqx.isAfter(receivedAt.plus(MAX_CLOCK_SKEW))) {
                occurredAt = emqx;
                timeSource = SessionRecoveryFact.TIME_SOURCE_EMQX;
            } else {
                log.warn("SESSION-RECOVERED | EMQX connected ts out of skew, fallback to VAGW receivedAt: skewMs={}",
                        Duration.between(receivedAt, emqx).toMillis());
            }
        }

        return new SessionRecoveryFact(eventId, SessionRecoveryFact.TYPE, hsmUid,
                normalize(context.vin()), sessionId, context.connectionGeneration(),
                occurredAt.toEpochMilli(), timeSource, wakeRequestId);
    }

    /**
     * 序列化为 wire JSON（snake_case + epoch millis）；{@code wake_request_id} 缺失时省略该键。
     */
    public String toJson(SessionRecoveryFact fact) {
        ObjectNode node = objectMapper.createObjectNode();
        node.put(KEY_EVENT_ID, fact.eventId());
        node.put(KEY_EVENT_TYPE, fact.eventType());
        node.put(KEY_HSM_UID, fact.hsmUid());
        node.put(KEY_VIN, fact.vin());
        node.put(KEY_SESSION_ID, fact.sessionId());
        node.put(KEY_CONNECTION_GENERATION, fact.connectionGeneration());
        node.put(KEY_OCCURRED_AT_MS, fact.occurredAtMs());
        node.put(KEY_TIME_SOURCE, fact.timeSource());
        if (fact.wakeRequestId() != null && !fact.wakeRequestId().isBlank()) {
            node.put(KEY_WAKE_REQUEST_ID, fact.wakeRequestId());
        }
        try {
            return objectMapper.writeValueAsString(node);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize SessionRecoveryFact", e);
        }
    }

    /**
     * 稳定 eventId（重试不变；重连换 generation 即换 id）。
     */
    public static String eventId(String brokerNode, String sessionId, String hsmUid, long generation) {
        String input = String.join("|",
                nullSafe(brokerNode), nullSafe(sessionId), normalize(hsmUid), Long.toString(generation), EVENT_SALT);
        return sha256Hex(input);
    }

    /** 身份摘要（日志/指标用，禁止输出完整 hsmUid） */
    public static String identityDigest(String hsmUid) {
        String normalized = normalize(hsmUid);
        return normalized == null ? null : sha256Hex(normalized).substring(0, 12);
    }

    private static String normalize(String value) {
        return value == null ? null : value.trim().toUpperCase(Locale.ROOT);
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return null;
    }

    private static String nullSafe(String value) {
        return value == null ? "" : value;
    }

    private static String sha256Hex(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(input.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
