package net.hwyz.iov.cloud.edd.vagw.infrastructure.route;

import lombok.RequiredArgsConstructor;
import net.hwyz.iov.cloud.edd.vagw.config.VagwFotaTopicProperties;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import org.springframework.stereotype.Component;

/**
 * 车辆消息路由目录（EDD-VAGW-DSN-CR-006 §3/§4 + EDD-VAGW-DSN-CR-008 §2 + EDD-VAGW-DSN-CR-021 §4.2）。
 * <p>
 * 每业务 service 一条 route：FOTA（{@code fota} → {@code vehicle.fota}）与 rvo
 * （{@code rvo} → {@code vehicle.rvo}）。route 字段全部为 per-route 表达，包含
 * 技术投递 Topic 与下行消费组，禁止跨业务复用同一常量（防串流）。
 * </p>
 * <p>
 * FOTA 行为零回归：{@code fotaRoute()} 的 Topic 名称、Key、QoS、消费组与
 * EDD-VAGW-DSN-CR-008 完全一致；新增的 {@code kafkaDeliveryTopic} /
 * {@code downlinkConsumerGroup} 两字段对 FOTA 传入原常量值。
 * </p>
 * <p>
 * rvo（EDD-VAGW-DSN-CR-021 §4.2）：downlinkTopic = {@code tsp.rvo.downlink}（旧名
 * {@code iov.vagw.down.rvo} 已废止，不新增、不别名、不双写），deliveryTopic =
 * {@code vagw.rvo.delivery}，消费组 = {@code edd-vagw-rvo-downlink}。
 * </p>
 * <p>
 * 约束：不得在此形成任意 Kafka／MQTT Topic 隧道；allowlist 拒绝未知 service、非法 PayloadType 与方向。
 * </p>
 */
@Component
@RequiredArgsConstructor
public class VehicleRouteCatalog {

    /** MQTT Topic segment 对应的业务 service（FOTA 固定） */
    public static final String FOTA_SERVICE = "vehicle.fota";
    /** MQTT Topic 的 service segment（vehicle/{device-key}/up/fota 中的 fota） */
    public static final String FOTA_TOPIC_SEGMENT = "fota";

    /** rvo 业务 service（EDD-VAGW-DSN-CR-021 §4.2） */
    public static final String RVO_SERVICE = "vehicle.rvo";
    /** rvo MQTT Topic segment（vehicle/{device-key}/up|down/rvo） */
    public static final String RVO_TOPIC_SEGMENT = "rvo";

    public static final String MQTT_UP_TEMPLATE = "vehicle/{device-key}/up/fota";
    public static final String MQTT_DOWN_TEMPLATE = "vehicle/{device-key}/down/fota";

    /**
     * FOTA 下行业务 Topic（VAGW 消费，ota.fota）。Producer 为 IOV-OTA。
     */
    public static final String KAFKA_DOWN_TOPIC = "ota.fota";

    /** rvo 下行业务 Topic（VAGW 消费，tsp.rvo.downlink）。Producer 为 IOV-TSP。 */
    public static final String RVO_KAFKA_DOWN_TOPIC = "tsp.rvo.downlink";

    /** GitHub/历史名（已废止，勿据以施工）：iov.vagw.down.rvo → tsp.rvo.downlink */

    /** Kafka 主 Topic Key 固定为 VIN（同 VIN 物理分区顺序） */
    public static final String KAFKA_KEY = "vin";

    public static final int QOS = 1;
    public static final String DOWNLINK_CONSUMER_GROUP = "edd-vagw-fota-downlink";
    /** rvo 下行消费组（不得复用 FOTA 常量） */
    public static final String RVO_DOWNLINK_CONSUMER_GROUP = "edd-vagw-rvo-downlink";

    private final VagwFotaTopicProperties fotaTopicProperties;
    private final VagwRvoProperties rvoProperties;

    /** FOTA 上行业务 Topic（VAGW Producer，默认 vagw.fota） */
    public String kafkaUpTopic() {
        return fotaTopicProperties.getUplinkTopic();
    }

    /** FOTA 技术投递结果 Topic（VAGW Producer，默认 vagw.fota.delivery） */
    public String kafkaDeliveryTopic() {
        return fotaTopicProperties.getDeliveryTopic();
    }

    /** FOTA 上行 DLQ（VAGW Producer，默认 vagw.fota.dlq.up） */
    public String upDlqTopic() {
        return fotaTopicProperties.getUplinkDlqTopic();
    }

    /** FOTA 下行 DLQ（VAGW Producer，默认 vagw.fota.dlq.down） */
    public String downDlqTopic() {
        return fotaTopicProperties.getDownlinkDlqTopic();
    }

    public RouteEntry fotaRoute() {
        return new RouteEntry(
                FOTA_TOPIC_SEGMENT,
                FOTA_SERVICE,
                MQTT_UP_TEMPLATE,
                MQTT_DOWN_TEMPLATE,
                kafkaUpTopic(),
                KAFKA_DOWN_TOPIC,
                upDlqTopic(),
                downDlqTopic(),
                KAFKA_KEY,
                QOS,
                kafkaDeliveryTopic(),
                DOWNLINK_CONSUMER_GROUP
        );
    }

    /**
     * rvo route（EDD-VAGW-DSN-CR-021 §4.2）：字段全部来自 {@link VagwRvoProperties}，
     * 与 FOTA 常量完全隔离。
     */
    public RouteEntry rvoRoute() {
        return new RouteEntry(
                rvoProperties.getTopicSegment(),
                rvoProperties.getService(),
                rvoProperties.mqttUpTemplate(),
                rvoProperties.mqttDownTemplate(),
                rvoProperties.getUplinkTopic(),
                rvoProperties.getDownlinkTopic(),
                rvoProperties.getUplinkDlqTopic(),
                rvoProperties.getDownlinkDlqTopic(),
                KAFKA_KEY,
                QOS,
                rvoProperties.getDeliveryTopic(),
                rvoProperties.getDownlinkConsumerGroup()
        );
    }

    /**
     * 单条 route 定义（CR §3 物理 Topic 表 + CR-021 D-021-02）。
     * <p>
     * {@code kafkaDeliveryTopic} 与 {@code downlinkConsumerGroup} 为 per-route 字段：
     * FOTA 传既有常量值（行为不变），rvo 传 vagw.rvo.delivery / edd-vagw-rvo-downlink。
     * </p>
     */
    public record RouteEntry(
            String mqttTopicSegment,
            String service,
            String mqttUpTemplate,
            String mqttDownTemplate,
            String kafkaUpTopic,
            String kafkaDownTopic,
            String upDlqTopic,
            String downDlqTopic,
            String kafkaKey,
            int qos,
            String kafkaDeliveryTopic,
            String downlinkConsumerGroup
    ) {
        public String mqttDownTopic(String deviceKey) {
            return mqttDownTemplate.replace("{device-key}", deviceKey);
        }

        public String mqttUpTopic(String deviceKey) {
            return mqttUpTemplate.replace("{device-key}", deviceKey);
        }
    }
}
