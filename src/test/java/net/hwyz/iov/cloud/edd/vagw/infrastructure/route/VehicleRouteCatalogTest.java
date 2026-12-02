package net.hwyz.iov.cloud.edd.vagw.infrastructure.route;

import net.hwyz.iov.cloud.edd.vagw.config.VagwFotaTopicProperties;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 车辆消息路由目录测试（EDD-VAGW-DSN-CR-008 §2 + EDD-VAGW-DSN-CR-021 §4.2）。
 * <p>
 * 验证 VAGW 作为 Producer 的 4 个 FOTA Topic 默认名称与 CR-008 目标一致、
 * 环境配置可覆盖、RouteEntry 字段映射正确，且 FOTA 下行业务 Topic 为 ota.fota；
 * 同时验证 rvo route 字段（T021-01）与 FOTA 零回归（per-route 投递 Topic/消费组互不串流）。
 * </p>
 */
@DisplayName("VehicleRouteCatalog 测试")
class VehicleRouteCatalogTest {

    private VehicleRouteCatalog catalog;

    @BeforeEach
    void setUp() {
        catalog = new VehicleRouteCatalog(new VagwFotaTopicProperties(), new VagwRvoProperties());
    }

    @Test
    @DisplayName("Producer Topic 默认名与 CR-008 目标一致")
    void defaultProducerTopicNames() {
        assertEquals("vagw.fota", catalog.kafkaUpTopic());
        assertEquals("vagw.fota.delivery", catalog.kafkaDeliveryTopic());
        assertEquals("vagw.fota.dlq.up", catalog.upDlqTopic());
        assertEquals("vagw.fota.dlq.down", catalog.downDlqTopic());
    }

    @Test
    @DisplayName("FOTA 下行业务 Topic 为 ota.fota")
    void downTopicUnchanged() {
        assertEquals("ota.fota", VehicleRouteCatalog.KAFKA_DOWN_TOPIC);
    }

    @Test
    @DisplayName("环境配置覆盖后 RouteEntry 反映目标名称")
    void configuredTopicNamesReflectedInRoute() {
        VagwFotaTopicProperties props = new VagwFotaTopicProperties();
        props.setUplinkTopic("vagw.fota.prod");
        props.setDeliveryTopic("vagw.fota.delivery.prod");
        props.setUplinkDlqTopic("vagw.fota.dlq.up.prod");
        props.setDownlinkDlqTopic("vagw.fota.dlq.down.prod");
        VehicleRouteCatalog configured = new VehicleRouteCatalog(props, new VagwRvoProperties());

        VehicleRouteCatalog.RouteEntry route = configured.fotaRoute();
        assertEquals("vagw.fota.prod", route.kafkaUpTopic());
        assertEquals("ota.fota", route.kafkaDownTopic());
        assertEquals("vagw.fota.dlq.up.prod", route.upDlqTopic());
        assertEquals("vagw.fota.dlq.down.prod", route.downDlqTopic());
        assertEquals("vehicle.fota", route.service());
        assertEquals("vin", route.kafkaKey());
    }

    @Test
    @DisplayName("MQTT 模板替换生成上下行 Topic")
    void mqttTopicTemplates() {
        VehicleRouteCatalog.RouteEntry route = catalog.fotaRoute();
        assertEquals("vehicle/DEVICE001/down/fota", route.mqttDownTopic("DEVICE001"));
        assertEquals("vehicle/DEVICE001/up/fota", route.mqttUpTopic("DEVICE001"));
    }

    // ------------------------------------------------------------------
    // EDD-VAGW-DSN-CR-021 §4.2：rvo route（T021-01）
    // ------------------------------------------------------------------

    @Test
    @DisplayName("rvo route 字段与 CR-021 §4.2 一致")
    void rvoRouteFields() {
        VehicleRouteCatalog.RouteEntry route = catalog.rvoRoute();

        assertEquals("rvo", route.mqttTopicSegment());
        assertEquals("vehicle.rvo", route.service());
        assertEquals("vehicle/{device-key}/up/rvo", route.mqttUpTemplate());
        assertEquals("vehicle/{device-key}/down/rvo", route.mqttDownTemplate());
        assertEquals("vehicle/VIN-A/down/rvo", route.mqttDownTopic("VIN-A"));
        assertEquals("vagw.rvo.uplink", route.kafkaUpTopic());
        assertEquals("tsp.rvo.downlink", route.kafkaDownTopic());
        assertEquals("vagw.rvo.delivery", route.kafkaDeliveryTopic());
        assertEquals("vagw.rvo.dlq.up", route.upDlqTopic());
        assertEquals("vagw.rvo.dlq.down", route.downDlqTopic());
        assertEquals("vin", route.kafkaKey());
        assertEquals(1, route.qos());
        assertEquals("edd-vagw-rvo-downlink", route.downlinkConsumerGroup());
    }

    @Test
    @DisplayName("旧 Topic 名 iov.vagw.down.rvo 已废止，不得出现")
    void legacyRvoDownlinkTopicGone() {
        assertNotEquals("iov.vagw.down.rvo", catalog.rvoRoute().kafkaDownTopic());
        assertEquals("tsp.rvo.downlink", VehicleRouteCatalog.RVO_KAFKA_DOWN_TOPIC);
    }

    @Test
    @DisplayName("rvo 与 FOTA 的投递 Topic / 消费组 / Key 完全隔离（防串流）")
    void rvoAndFotaRoutesIsolated() {
        VehicleRouteCatalog.RouteEntry fota = catalog.fotaRoute();
        VehicleRouteCatalog.RouteEntry rvo = catalog.rvoRoute();

        assertNotEquals(fota.kafkaUpTopic(), rvo.kafkaUpTopic());
        assertNotEquals(fota.kafkaDownTopic(), rvo.kafkaDownTopic());
        assertNotEquals(fota.kafkaDeliveryTopic(), rvo.kafkaDeliveryTopic());
        assertNotEquals(fota.upDlqTopic(), rvo.upDlqTopic());
        assertNotEquals(fota.downDlqTopic(), rvo.downDlqTopic());
        assertNotEquals(fota.downlinkConsumerGroup(), rvo.downlinkConsumerGroup());
        // Kafka Key 全期 = VIN（含 rvo），只有 vagw.device.online 例外（Key=hsmUid）
        assertEquals(fota.kafkaKey(), rvo.kafkaKey());
    }

    @Test
    @DisplayName("FOTA route 零回归：既有 Topic/Key/QoS/消费组不变，投递 Topic 为 vagw.fota.delivery")
    void fotaRouteUnchanged() {
        VehicleRouteCatalog.RouteEntry fota = catalog.fotaRoute();

        assertEquals("fota", fota.mqttTopicSegment());
        assertEquals("vehicle.fota", fota.service());
        assertEquals("vagw.fota", fota.kafkaUpTopic());
        assertEquals("ota.fota", fota.kafkaDownTopic());
        assertEquals("vagw.fota.dlq.up", fota.upDlqTopic());
        assertEquals("vagw.fota.dlq.down", fota.downDlqTopic());
        assertEquals("vagw.fota.delivery", fota.kafkaDeliveryTopic());
        assertEquals("edd-vagw-fota-downlink", fota.downlinkConsumerGroup());
        assertEquals(1, fota.qos());
    }

    @Test
    @DisplayName("rvo 环境配置覆盖后生效（vagw.rvo.*）")
    void rvoRouteReflectsConfiguration() {
        VagwRvoProperties rvo = new VagwRvoProperties();
        rvo.setUplinkTopic("vagw.rvo.uplink.staging");
        rvo.setDeliveryTopic("vagw.rvo.delivery.staging");
        rvo.setDownlinkTopic("tsp.rvo.downlink.staging");
        rvo.setDownlinkConsumerGroup("edd-vagw-rvo-downlink-staging");
        VehicleRouteCatalog configured =
                new VehicleRouteCatalog(new VagwFotaTopicProperties(), rvo);

        VehicleRouteCatalog.RouteEntry route = configured.rvoRoute();
        assertEquals("vagw.rvo.uplink.staging", route.kafkaUpTopic());
        assertEquals("vagw.rvo.delivery.staging", route.kafkaDeliveryTopic());
        assertEquals("tsp.rvo.downlink.staging", route.kafkaDownTopic());
        assertEquals("edd-vagw-rvo-downlink-staging", route.downlinkConsumerGroup());
    }
}
