package net.hwyz.iov.cloud.edd.vagw.model.dto;

/**
 * 唤醒请求 DTO（EDD-VAGW-DSN-CR-021 §19.2.1）。
 * <p>
 * 消费 {@code tsp.rvo.wake}（Key=VIN，UTF-8 JSON ≤2 KB，snake_case + epoch millis）。
 * 字段名与 §19.2.1 严格一致：{@code wake_request_id / operation_id / vin / reason /
 * requested_at_ms / timeout_seconds}；禁止 camelCase 别名与 ISO-8601 时间。
 * </p>
 * <p>
 * 本 DTO 只承载已通过解析校验的请求；不可解析的报文不构造本对象（直接 DLQ，不产结果，S2）。
 * </p>
 */
public record RvoWakeRequest(
        String wakeRequestId,
        String operationId,
        String vin,
        String reason,
        Long requestedAtMs,
        int timeoutSeconds) {
}
