package net.hwyz.iov.cloud.edd.vagw.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * 会话恢复事实（{@code vagw.session.recovered}）配置（EDD-VAGW-DSN-CR-021 §5.4 / §19.3）。
 * <p>
 * 本期（阶段 0）{@code publish-always=false}：TSP 无常驻消费者、不申请读 ACL，
 * 仅在存在未结唤醒登记时才会发布；无登记时零写入。会话事实与安全事实
 * {@code vagw.device.online}（Key=hsmUid，VIAM 消费）完全独立。
 * </p>
 * <p>
 * 事件字段为 snake_case + epoch millis：event_id / event_type=SESSION_RECOVERED / hsm_uid / vin /
 * session_id / connection_generation / occurred_at_ms / time_source /（可选）wake_request_id；
 * 禁止任何 {@code session_restored} 类布尔结果字段。
 * </p>
 */
@Data
@Component
@ConfigurationProperties(prefix = "vagw.session-fact")
public class VagwSessionFactProperties {

    /** 会话恢复事实 Topic（VAGW Producer；本期无消费者，仍纳入 Provisioning Catalog 预创建） */
    private String topic = "vagw.session.recovered";

    /** 是否允许生产；false 时直接不发布（Topic 保留，不删除） */
    private boolean enabled = true;

    /** ★ 本期（阶段 0）固定 false：仅存在未结唤醒登记时发布，无消费者，不得反转为事件驱动权威 */
    private boolean publishAlways = false;

    /** Outbox 单轮批量（复用 CR-012 范式；本期实际写入接近零） */
    private int outboxBatchSize = 100;

    /** Outbox 发布间隔（毫秒） */
    private long publishIntervalMs = 5_000L;

    /** 发布超时（每批单条发送等待上限） */
    private Duration publishTimeout = Duration.ofSeconds(3);

    /** 待发布租约（多实例场景下未完成项的重新可领取时间） */
    private Duration leaseTimeout = Duration.ofSeconds(30);

    /** event_id 去重记录保留时长（发布成功后保留，供至少一次投递幂等去重） */
    private Duration dedupTtl = Duration.ofDays(7);
}
