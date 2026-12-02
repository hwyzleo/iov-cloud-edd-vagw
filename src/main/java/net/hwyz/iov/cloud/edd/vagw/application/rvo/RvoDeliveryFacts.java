package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import vagw.v1.Delivery;

/**
 * 技术投递事实 stage 受控词表与 TSP technicalStatus 派生（EDD-VAGW-DSN-CR-021 §4.4 / §16.3.1 / §18.8.2）。
 * <p>
 * {@code stage} 受控词表：{@code DOWNLINK_RECEIVED}（既有）、{@code WAKE_GATE}、{@code SESSION_RECOVERY}
 * （后两者已由 PAR-PROTO-DSN-CR-013／014 正式登记为 RVO profile 合法 stage，见 EDD-VAGW-DSN-CR-022）。
 * </p>
 * <p>
 * {@code technicalStatus} 是 <b>IOV-TSP 侧派生视图</b>，<b>不是</b> {@code vagw.rvo.delivery} 的 JSON 键
 * （delivery JSON 与 proto 严格 1:1 + EX-01/EX-02，禁止新增字段）。本类只提供派生规则，供跨端联调
 * 与契约测试断言使用，不得写入线格式。
 * </p>
 */
public final class RvoDeliveryFacts {

    /** 既有 stage：下行已收到并完成技术处理 */
    public static final String STAGE_DOWNLINK_RECEIVED = "DOWNLINK_RECEIVED";
    /** 唤醒门控结论 stage（EX-02） */
    public static final String STAGE_WAKE_GATE = "WAKE_GATE";
    /** 会话恢复观测 stage（EX-02） */
    public static final String STAGE_SESSION_RECOVERY = "SESSION_RECOVERY";

    private RvoDeliveryFacts() {
    }

    /**
     * TSP 对外 technicalStatus 四值（EDD-VAGW-DSN-CR-021 §16.3.1）。
     * <p>禁止 OFFLINE→UNKNOWN、REJECTED→OFFLINE、UNKNOWN→ACCEPTED，禁止任一映射为业务终态。</p>
     */
    public enum TechnicalStatus {
        /** OUTCOME_ACCEPTED：仅技术接管，不等于车端收到/执行成功 */
        ACCEPTED,
        /** OUTCOME_REJECTED + 其它 reason：确定性技术拒绝 */
        REJECTED,
        /** OUTCOME_REJECTED + reason=VEHICLE_OFFLINE：确认未下发，严禁并入 UNKNOWN */
        OFFLINE,
        /** OUTCOME_UNKNOWN（reason 省略）：结果未知，不得提升为成功、不得当作 OFFLINE */
        UNKNOWN
    }

    /**
     * 由 proto 事实派生 TSP technicalStatus。
     *
     * @param outcome proto Outcome（不得为 OUTCOME_UNSPECIFIED）
     * @param reason  DeliveryReason 名称（ACCEPTED / UNKNOWN 时为空）
     */
    public static TechnicalStatus technicalStatusOf(Delivery.Outcome outcome, String reason) {
        if (outcome == null || outcome == Delivery.Outcome.OUTCOME_UNSPECIFIED) {
            throw new IllegalArgumentException("outcome must be ACCEPTED/REJECTED/UNKNOWN");
        }
        return switch (outcome) {
            case OUTCOME_ACCEPTED -> TechnicalStatus.ACCEPTED;
            case OUTCOME_UNKNOWN -> TechnicalStatus.UNKNOWN;
            case OUTCOME_REJECTED -> "VEHICLE_OFFLINE".equals(reason)
                    ? TechnicalStatus.OFFLINE
                    : TechnicalStatus.REJECTED;
            default -> throw new IllegalArgumentException("unsupported outcome: " + outcome);
        };
    }
}
