package net.hwyz.iov.cloud.edd.vagw.config;

import jakarta.annotation.PostConstruct;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Set;

/**
 * VAGW rvo 接入与唤醒适配配置（EDD-VAGW-DSN-CR-021 §4.2 / §6 / §19.4）。
 * <p>
 * 唯一配置源：{@code VehicleRouteCatalog.rvoRoute()}、{@code VagwRvoTopicDefinitionProvider}、
 * rvo 上行/下行桥接、唤醒消费者/生产者共同读取本配置，不在代码中硬编码 Topic 名称。
 * </p>
 * <p>
 * 约束（G-021-5 / I-021-11）：rvo 只使用 {@code vagw.rvo.*} 与 {@code tsp.rvo.*} 规范名称；
 * {@code iov.vagw.down.rvo} 为目录外旧名，不得新增、不得别名、不得双写。
 * 本期 Envelope 不含 signature/nonce，VAGW 无验签分支（§19.5）。
 * </p>
 */
@Data
@Component
@ConfigurationProperties(prefix = "vagw.rvo")
public class VagwRvoProperties {

    /** rvo 能力总开关；关闭时取消 MQTT 订阅与 Kafka 下行/唤醒消费，不删 Topic */
    private boolean enabled = true;

    /** Envelope.service 固定值（协议级门禁） */
    private String service = "vehicle.rvo";

    /** Envelope.protocol_version 固定值（精确匹配，不解析 major） */
    private String protocolVersion = "rvo-v1";

    /** 协议 major（仅审计/日志） */
    private int protocolMajor = 1;

    /** MQTT Topic service segment（vehicle/{device-key}/up|down/rvo） */
    private String topicSegment = "rvo";

    /** Envelope bytes 上限；超限进 DLQ，不截断、不分片 */
    private long maxEnvelopeBytes = 65_536L;

    /** Envelope.payload 上限；超限进 DLQ */
    private long maxPayloadBytes = 32_768L;

    /** rvo 上行业务 Topic（VAGW Producer，单流） */
    private String uplinkTopic = "vagw.rvo.uplink";

    /** rvo 下行业务 Topic（IOV-TSP Producer，VAGW 仅消费；旧名 iov.vagw.down.rvo 已废止） */
    private String downlinkTopic = "tsp.rvo.downlink";

    /** rvo 技术投递事实 Topic（VAGW Producer，GatewayDeliveryStatus 的 JSON 编码） */
    private String deliveryTopic = "vagw.rvo.delivery";

    /** rvo 上行 DLQ（VAGW Producer） */
    private String uplinkDlqTopic = "vagw.rvo.dlq.up";

    /** rvo 下行 DLQ（VAGW Producer） */
    private String downlinkDlqTopic = "vagw.rvo.dlq.down";

    /** rvo 下行消费组（不得复用 FOTA 常量，防串流） */
    private String downlinkConsumerGroup = "edd-vagw-rvo-downlink";

    /** rvo 下行消费者并发度 */
    private int downlinkConcurrency = 3;

    /** 上行 produce 有限重试次数 */
    private int uplinkProduceRetries = 3;

    /** 上行 produce 重试间隔（毫秒） */
    private long uplinkProduceRetryDelayMs = 500L;

    /** Producer Topic 分区数；0 = 继承 vagw.kafka.topic-provisioning.partitions */
    private int partitions = 0;

    /** Producer Topic 副本数；0 = 继承 vagw.kafka.topic-provisioning.replication-factor */
    private short replicationFactor = 0;

    /** 唤醒（Kafka 入口/出口，非 route） */
    private Wake wake = new Wake();

    /** delivery profile 生产控制（EDD-VAGW-DSN-CR-022 §4.5） */
    private DeliveryConfig delivery = new DeliveryConfig();

    /** Envelope.payload_type 前缀 allowlist（= service + ".v1."） */
    public String payloadTypePrefix() {
        return service + ".v1.";
    }

    /** MQTT 上行 Topic 模板 */
    public String mqttUpTemplate() {
        return "vehicle/{device-key}/up/" + topicSegment;
    }

    /** MQTT 下行 Topic 模板 */
    public String mqttDownTemplate() {
        return "vehicle/{device-key}/down/" + topicSegment;
    }

    /**
     * 启动校验（fail-fast）：唤醒默认观测窗口越界即终止启动，不做静默纠正。
     */
    @PostConstruct
    void validate() {
        if (wake == null) {
            throw new IllegalStateException("vagw.rvo.wake must not be null");
        }
        if (delivery == null) {
            throw new IllegalStateException("vagw.rvo.delivery must not be null");
        }
        if (wake.getDefaultTimeoutSeconds() < 1 || wake.getDefaultTimeoutSeconds() > 300) {
            throw new IllegalStateException(
                    "vagw.rvo.wake.default-timeout-seconds must be within 1..300 (got: "
                            + wake.getDefaultTimeoutSeconds() + ")");
        }
        if (wake.getMergeWindowMs() <= 0) {
            throw new IllegalStateException("vagw.rvo.wake.merge-window-ms must be > 0");
        }
        if (wake.getIdempotencyTtl() == null || wake.getIdempotencyTtl().isNegative()
                || wake.getIdempotencyTtl().isZero()) {
            throw new IllegalStateException("vagw.rvo.wake.idempotency-ttl must be > 0");
        }
        if (wake.getRateLimit().getPerDevicePerMinute() <= 0 || wake.getRateLimit().getGlobalPerSecond() <= 0) {
            throw new IllegalStateException("vagw.rvo.wake.rate-limit values must be > 0");
        }
    }

    /**
     * 唤醒子配置（EDD-VAGW-DSN-CR-021 §19.2 / §19.4）。
     * <p>
     * 入口 {@code tsp.rvo.wake}、出口 {@code vagw.rvo.wake}；均为 JSON（snake_case + epoch millis），
     * 禁止 camelCase 别名与 ISO-8601 时间，禁止 {@code session_restored} / {@code merged} / {@code errorCode}。
     * </p>
     */
    @Data
    public static class Wake {

        /** 唤醒通道开关；false 时结论恒为 CHANNEL_NOT_CONFIGURED（TSP 侧判 WAKE_NOT_SUPPORTED） */
        private boolean enabled = false;

        /** 通道适配器：本期仅 NONE / STUB */
        private String adapter = "NONE";

        /** 唤醒请求 Topic（IOV-TSP Producer，VAGW 消费） */
        private String requestTopic = "tsp.rvo.wake";

        /** 唤醒结果 Topic（VAGW Producer） */
        private String resultTopic = "vagw.rvo.wake";

        /** 唤醒请求消费组 */
        private String consumerGroup = "edd-vagw-rvo-wake";

        /** 唤醒请求消费者并发度 */
        private int consumerConcurrency = 2;

        /** 唤醒请求 JSON 上限（超出即不可解析 → DLQ，不产结果） */
        private long maxRequestBytes = 2_048L;

        /** 结果生产超时（S1：每请求恰一条结果 ≤2s） */
        private long resultProduceTimeoutMs = 2_000L;

        /** 按设备合并窗口：窗口内不同 wake_request_id 只派发一次通道 */
        private long mergeWindowMs = 3_000L;

        /** 幂等快照保留时长（同 wake_request_id 重放返回同一结论） */
        private Duration idempotencyTtl = Duration.ofMinutes(10);

        /** 会话恢复观测窗口缺省值（1..300） */
        private int defaultTimeoutSeconds = 45;

        /** 限频 */
        private RateLimit rateLimit = new RateLimit();

        /** 未结唤醒登记（wake:pending）在观测窗口之外的额外保留秒数 */
        private long pendingTtlMarginSeconds = 30L;

        /** 结果生产失败重试次数（超限写 DLQ） */
        private int resultProduceRetries = 3;

        /** 受支持的通道适配器（本期仅 NONE / STUB） */
        public static Set<String> supportedAdapters() {
            return Set.of("NONE", "STUB");
        }
    }

    /** 唤醒限频配置 */
    @Data
    public static class RateLimit {

        /** 每设备每分钟受理上限 */
        private int perDevicePerMinute = 3;

        /** 全局限频（进程内滑窗，每实例） */
        private int globalPerSecond = 50;
    }

    /**
     * delivery profile 生产控制（EDD-VAGW-DSN-CR-022 §4.5）。
     * <p>
     * {@code WAKE_GATE}／{@code SESSION_RECOVERY} 属 RVO profile 新 stage；只有 IOV-TSP 已具备容忍读取
     * （新 stage、{@code original_message_id} absent、{@code gateway_trace_id}）后才可打开。
     * 关闭时禁止改写 stage、写空串或降级成其他 stage。
     * </p>
     */
    @Data
    public static class DeliveryConfig {

        /** 新 stage（WAKE_GATE／SESSION_RECOVERY）生产开关；默认关闭 */
        private boolean extendedStagesEnabled = false;
    }
}
