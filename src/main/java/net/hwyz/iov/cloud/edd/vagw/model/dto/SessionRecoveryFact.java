package net.hwyz.iov.cloud.edd.vagw.model.dto;

/**
 * 会话恢复业务连接事实（EDD-VAGW-DSN-CR-021 §4.9 / §19.3）。
 * <p>
 * 生产 {@code vagw.session.recovered}（Key=VIN，UTF-8 JSON，snake_case + epoch millis）。
 * 字段与 §19.3 严格一致：{@code event_id / event_type=SESSION_RECOVERED / hsm_uid / vin /
 * session_id / connection_generation / occurred_at_ms / time_source / wake_request_id?}。
 * </p>
 * <p>
 * 语义边界：本事实只证明「该 VIN 在存在未结唤醒登记的前提下观测到可信会话恢复」，
 * 不是安全事实、不推进任何业务状态，也不表达「操作已下发／已执行成功」。
 * 与 {@code vagw.device.online}（Key=hsmUid，安全事实，VIAM 消费）完全独立，不混用、不双写。
 * </p>
 */
public record SessionRecoveryFact(
        String eventId,
        String eventType,
        String hsmUid,
        String vin,
        String sessionId,
        long connectionGeneration,
        long occurredAtMs,
        String timeSource,
        String wakeRequestId) {

    /** 固定事件类型 */
    public static final String TYPE = "SESSION_RECOVERED";
    /** occurredAt 来源：EMQX 连接建立时间 */
    public static final String TIME_SOURCE_EMQX = "EMQX";
    /** occurredAt 来源：VAGW 接收时间（EMQX 时间缺失或明显越界） */
    public static final String TIME_SOURCE_VAGW_RECEIVED = "VAGW_RECEIVED";
}
