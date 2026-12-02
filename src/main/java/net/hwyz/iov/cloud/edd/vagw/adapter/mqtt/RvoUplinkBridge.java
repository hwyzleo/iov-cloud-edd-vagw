package net.hwyz.iov.cloud.edd.vagw.adapter.mqtt;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoUplinkService;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.LogMask;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.route.VehicleRouteCatalog;
import net.hwyz.iov.cloud.edd.vagw.mqtt.UplinkSubscriptionHandler;
import net.hwyz.iov.cloud.edd.vagw.service.VagwMqttSubscriptionMetrics;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * rvo 上行入口 Adapter（EDD-VAGW-DSN-CR-021 §4.2 / §5.1）。
 * <p>
 * 仅受理 {@code vehicle/{device-key}/up/rvo}（{@code $share/vagw/vehicle/+/up/rvo} 共享订阅）；
 * 与 FOTA / keyprov 入口 Adapter 保持独立链路（并发池、协议校验、下游 Topic 互不合并，US-015）。
 * 上行单流：不按 payload 类型拆流、不建第二个 MQTT 上行 Topic（G-021-3 / G-021-5）。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "vagw.rvo", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RvoUplinkBridge implements UplinkSubscriptionHandler {

    /** 业务 service 名（metrics 标签） */
    public static final String SERVICE = "rvo";

    private final RvoUplinkService uplinkService;
    private final VagwRvoProperties properties;
    private final VagwMqttSubscriptionMetrics metrics;

    @Override
    public String service() {
        return SERVICE;
    }

    @Override
    public String topicSegment() {
        return properties.getTopicSegment();
    }

    @Override
    public void handleUplink(String topic, byte[] payload) {
        String[] parts = topic.split("/");
        if (parts.length < 4 || !"vehicle".equals(parts[0]) || !"up".equals(parts[2])) {
            metrics.uplinkRejected(SERVICE, "invalid_topic_format");
            log.warn("Invalid rvo uplink topic format, rejected");
            return;
        }
        String deviceKey = parts[1];
        String segment = parts[3];
        if (!properties.getTopicSegment().equals(segment)) {
            metrics.uplinkRejected(SERVICE, "service_not_allowlisted");
            log.warn("rvo uplink service segment rejected (allowlist): deviceKey={}",
                    LogMask.mask(deviceKey));
            return;
        }
        RvoUplinkService.UplinkResult result = uplinkService.processUpload(payload, deviceKey);
        if (!result.ok()) {
            metrics.uplinkRejected(SERVICE, result.reason());
            log.warn("rvo uplink processing failed: deviceKey={}, reason={}",
                    LogMask.mask(deviceKey), result.reason());
        }
    }
}
