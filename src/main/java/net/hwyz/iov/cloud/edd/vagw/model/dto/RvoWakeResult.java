package net.hwyz.iov.cloud.edd.vagw.model.dto;

/**
 * 唤醒结果 DTO（EDD-VAGW-DSN-CR-021 §19.2.2）。
 * <p>
 * 生产 {@code vagw.rvo.wake}（Key=VIN，UTF-8 JSON）。字段与 §19.2.2 严格一致：
 * {@code wake_request_id / operation_id / vin / accepted / channel / reject_reason? /
 * detail_reason? / occurred_at_ms}。
 * </p>
 * <p>
 * 禁止键：{@code errorCode}/{@code 804xxx}、{@code merged}、{@code session_restored}
 * （或任何等价「会话已恢复/已上线」标志）、任何业务字段（outcome/state/result/reason_code）。
 * 语义：{@code accepted=true} 仅表示通道受理，≠ 已上线 / 会话已恢复 / 已下发 / 操作成功。
 * </p>
 */
public record RvoWakeResult(
        String wakeRequestId,
        String operationId,
        String vin,
        boolean accepted,
        String channel,
        String rejectReason,
        String detailReason,
        long occurredAtMs) {

    /** 回填请求标识、复用通道结论（合并/幂等回放，仅换 occurred_at_ms） */
    public RvoWakeResult replayFor(RvoWakeRequest request, long nowMs) {
        return new RvoWakeResult(request.wakeRequestId(), request.operationId(), request.vin(),
                accepted, channel, rejectReason, detailReason, nowMs);
    }
}
