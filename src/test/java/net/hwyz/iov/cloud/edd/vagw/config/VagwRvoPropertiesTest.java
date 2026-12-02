package net.hwyz.iov.cloud.edd.vagw.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * rvo / 会话事实配置默认值测试（EDD-VAGW-DSN-CR-021 §19.4 / §19.3 / T021-24）。
 * <p>
 * 验证 Topic 名称、消费组、唤醒默认关闭（adapter=NONE）、
 * {@code session-fact.publish-always=false}（本期无消费者）、时间契约与限频默认值。
 * </p>
 */
@DisplayName("VagwRvoProperties / VagwSessionFactProperties 测试")
class VagwRvoPropertiesTest {

    @Test
    @DisplayName("rvo Topic / 消费组默认值与 CR-021 §19.4 一致")
    void rvoDefaults() {
        VagwRvoProperties properties = new VagwRvoProperties();

        assertTrue(properties.isEnabled());
        assertEquals("vehicle.rvo", properties.getService());
        assertEquals("rvo-v1", properties.getProtocolVersion());
        assertEquals("rvo", properties.getTopicSegment());
        assertEquals(65_536L, properties.getMaxEnvelopeBytes());
        assertEquals(32_768L, properties.getMaxPayloadBytes());
        assertEquals("vagw.rvo.uplink", properties.getUplinkTopic());
        assertEquals("tsp.rvo.downlink", properties.getDownlinkTopic());
        assertEquals("vagw.rvo.delivery", properties.getDeliveryTopic());
        assertEquals("vagw.rvo.dlq.up", properties.getUplinkDlqTopic());
        assertEquals("vagw.rvo.dlq.down", properties.getDownlinkDlqTopic());
        assertEquals("edd-vagw-rvo-downlink", properties.getDownlinkConsumerGroup());
        assertEquals("vehicle.rvo.v1.", properties.payloadTypePrefix());
        assertEquals("vehicle/{device-key}/up/rvo", properties.mqttUpTemplate());
        assertEquals("vehicle/{device-key}/down/rvo", properties.mqttDownTemplate());
        assertEquals(0, properties.getPartitions(), "0=继承 topic-provisioning");
        assertEquals(0, properties.getReplicationFactor(), "0=继承 topic-provisioning");
    }

    @Test
    @DisplayName("CR-022：delivery.extended-stages-enabled 默认 false（新 stage 生产关）")
    void deliveryDefaults() {
        VagwRvoProperties properties = new VagwRvoProperties();
        assertNotNull(properties.getDelivery());
        assertFalse(properties.getDelivery().isExtendedStagesEnabled());
    }

    @Test
    @DisplayName("唤醒默认关闭：enabled=false、adapter=NONE（结论恒为 CHANNEL_NOT_CONFIGURED）")
    void wakeDefaults() {
        VagwRvoProperties.Wake wake = new VagwRvoProperties().getWake();

        assertFalse(wake.isEnabled());
        assertEquals("NONE", wake.getAdapter());
        assertEquals("tsp.rvo.wake", wake.getRequestTopic());
        assertEquals("vagw.rvo.wake", wake.getResultTopic());
        assertEquals("edd-vagw-rvo-wake", wake.getConsumerGroup());
        assertEquals(2_048L, wake.getMaxRequestBytes());
        assertEquals(2_000L, wake.getResultProduceTimeoutMs());
        assertEquals(3_000L, wake.getMergeWindowMs());
        assertEquals(600_000L, wake.getIdempotencyTtl().toMillis());
        assertEquals(45, wake.getDefaultTimeoutSeconds());
        assertEquals(3, wake.getRateLimit().getPerDevicePerMinute());
        assertEquals(50, wake.getRateLimit().getGlobalPerSecond());
    }

    @Test
    @DisplayName("default-timeout-seconds 越界 → 启动校验失败（1..300）")
    void defaultTimeoutRangeValidated() {
        VagwRvoProperties properties = new VagwRvoProperties();
        properties.getWake().setDefaultTimeoutSeconds(0);
        assertThrows(IllegalStateException.class, properties::validate);

        properties.getWake().setDefaultTimeoutSeconds(301);
        assertThrows(IllegalStateException.class, properties::validate);

        properties.getWake().setDefaultTimeoutSeconds(300);
        assertDoesNotThrow(properties::validate);
    }

    @Test
    @DisplayName("会话恢复事实默认 enabled=true 但 publish-always=false（本期无消费者）")
    void sessionFactDefaults() {
        VagwSessionFactProperties properties = new VagwSessionFactProperties();

        assertEquals("vagw.session.recovered", properties.getTopic());
        assertTrue(properties.isEnabled());
        assertFalse(properties.isPublishAlways(),
                "★ v0.5（M-12）：本期无常驻消费者，publish-always 必须为 false");
        assertEquals(100, properties.getOutboxBatchSize());
        assertEquals(5_000L, properties.getPublishIntervalMs());
    }
}
