package net.hwyz.iov.cloud.edd.vagw.application.rvo.session;

import com.fasterxml.jackson.databind.ObjectMapper;
import net.hwyz.iov.cloud.edd.vagw.model.deviceonline.AdmissionSessionContext;
import net.hwyz.iov.cloud.edd.vagw.model.dto.MqttEventRequest;
import net.hwyz.iov.cloud.edd.vagw.model.dto.SessionRecoveryFact;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 会话恢复事实工厂测试（EDD-VAGW-DSN-CR-021 §4.9 / §19.3）。
 * <p>
 * 覆盖：稳定 eventId（重连换 generation 即换 id）、snake_case + epoch millis 线格式、
 * {@code wake_request_id} 缺省省略、时间来源（EMQX 偏差门禁）。
 * </p>
 */
@DisplayName("SessionRecoveryFactFactory 测试")
class SessionRecoveryFactFactoryTest {

    private static final String VIN = "LSGJA52U1NH000001";
    private static final Instant RECEIVED_AT = Instant.parse("2026-12-02T02:00:00Z");

    private SessionRecoveryFactFactory factory;

    @BeforeEach
    void setUp() {
        factory = new SessionRecoveryFactFactory(new ObjectMapper());
    }

    private AdmissionSessionContext context(long generation) {
        return new AdmissionSessionContext("hsm-01", VIN, "cert-1", "client1", "10.0.0.1", 4,
                generation, RECEIVED_AT.minusSeconds(5), RECEIVED_AT.plusSeconds(60),
                "decision-1", 7L, 1L);
    }

    private MqttEventRequest request(Long ts) {
        MqttEventRequest request = new MqttEventRequest();
        request.setClientId("client1");
        request.setSessionId("sess-1");
        request.setNode("node-a");
        request.setTimestamp(ts);
        return request;
    }

    @Test
    @DisplayName("稳定 eventId：同输入同值；generation / sessionId 变化即变化")
    void eventIdIsStableAndGenerationScoped() {
        String base = SessionRecoveryFactFactory.eventId("node-a", "sess-1", "hsm-01", 7L);
        assertEquals(base, SessionRecoveryFactFactory.eventId("node-a", "sess-1", " hsm-01 ", 7L),
                "hsmUid 归一化后应得到同一 eventId");
        assertNotEquals(base, SessionRecoveryFactFactory.eventId("node-a", "sess-1", "hsm-01", 8L));
        assertNotEquals(base, SessionRecoveryFactFactory.eventId("node-a", "sess-2", "hsm-01", 7L));
        assertNotEquals(base, SessionRecoveryFactFactory.eventId("node-b", "sess-1", "hsm-01", 7L));
    }

    @Test
    @DisplayName("线格式：snake_case + epoch millis + event_type=SESSION_RECOVERED")
    void jsonMatchesDesignFields() {
        SessionRecoveryFact fact = factory.create(context(7L), request(RECEIVED_AT.toEpochMilli()),
                "WAKE1", RECEIVED_AT);
        String json = factory.toJson(fact);

        assertTrue(json.contains("\"event_id\":\"" + fact.eventId() + "\""));
        assertTrue(json.contains("\"event_type\":\"SESSION_RECOVERED\""));
        assertTrue(json.contains("\"hsm_uid\":\"HSM-01\""), "hsmUid 必须归一化为大写");
        assertTrue(json.contains("\"vin\":\"" + VIN + "\""));
        assertTrue(json.contains("\"session_id\":\"sess-1\""));
        assertTrue(json.contains("\"connection_generation\":7"));
        assertTrue(json.contains("\"occurred_at_ms\":" + RECEIVED_AT.toEpochMilli()));
        assertTrue(json.contains("\"time_source\":\"EMQX\""));
        assertTrue(json.contains("\"wake_request_id\":\"WAKE1\""));
        assertFalse(json.contains("\"eventId\""), "禁止 camelCase 键");
    }

    @Test
    @DisplayName("publish-always 场景：wake_request_id 缺省省略该键（不写空串）")
    void wakeRequestIdOmittedWhenAbsent() {
        String json = factory.toJson(factory.create(context(7L), request(null), null, RECEIVED_AT));

        assertFalse(json.contains("wake_request_id"));
        assertTrue(json.contains("\"time_source\":\"VAGW_RECEIVED\""), "无 EMQX 时间时回退接收时间");
    }

    @Test
    @DisplayName("EMQX 时间超出 5 分钟偏差 → 回退 VAGW 接收时间，不采信越界时间")
    void emqxTimeOutOfSkewFallsBack() {
        long skewed = RECEIVED_AT.plusSeconds(600).toEpochMilli();

        SessionRecoveryFact fact = factory.create(context(7L), request(skewed), null, RECEIVED_AT);

        assertEquals(SessionRecoveryFact.TIME_SOURCE_VAGW_RECEIVED, fact.timeSource());
        assertEquals(RECEIVED_AT.toEpochMilli(), fact.occurredAtMs());
    }
}
