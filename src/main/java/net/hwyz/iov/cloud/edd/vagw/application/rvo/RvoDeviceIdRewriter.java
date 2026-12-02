package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import vehicle.common.v1.Envelope;

import java.util.Arrays;

/**
 * rvo 下行 device_id 改写器（EDD-VAGW-DSN-CR-021 D-021-03 / §18.3 步骤 8）。
 * <p>
 * 这是「上行 bytes 永不改写」原则的<b>唯一例外</b>，且只允许改写 {@code device_id}：
 * <ul>
 *   <li>空 → 填充会话当前 hsmUid；</li>
 *   <li>非空且 ≠ 会话 hsmUid → 拒绝（DEVICE_MISMATCH），绝不静默覆盖；</li>
 *   <li>改写后断言：除 {@code device_id} 外所有字段（含 payload bytes / unknown fields）逐字段等值。</li>
 * </ul>
 * </p>
 */
public final class RvoDeviceIdRewriter {

    private RvoDeviceIdRewriter() {
    }

    /** 改写结论 */
    public enum Outcome {
        /** 不需要改写（device_id 已等于 hsmUid） */
        UNCHANGED,
        /** device_id 为空，已填充 hsmUid */
        FILLED,
        /** device_id 非空且与会话 hsmUid 不一致 → 拒绝 */
        MISMATCH
    }

    /**
     * 改写结果。
     *
     * @param outcome 结论
     * @param bytes   改写后的 bytes（UNCHANGED 时返回入参同一数组；MISMATCH 时为原始 bytes）
     */
    public record Result(Outcome outcome, byte[] bytes) {
    }

    /**
     * 按会话 hsmUid 改写 device_id。
     *
     * @param original 原始 Envelope（已成功解析）
     * @param rawBytes 原始 Envelope bytes（事实来源，未改写时原样返回）
     * @param hsmUid   会话当前 hsmUid
     */
    public static Result rewrite(Envelope.VehicleMessageEnvelope original, byte[] rawBytes, String hsmUid) {
        if (hsmUid == null || hsmUid.isBlank()) {
            throw new IllegalArgumentException("hsmUid must not be blank for rvo downlink rewrite");
        }
        String current = original.getDeviceId();
        if (!current.isBlank()) {
            if (current.equalsIgnoreCase(hsmUid)) {
                return new Result(Outcome.UNCHANGED, rawBytes);
            }
            return new Result(Outcome.MISMATCH, rawBytes);
        }
        Envelope.VehicleMessageEnvelope rewritten = original.toBuilder().setDeviceId(hsmUid).build();
        byte[] rewrittenBytes = rewritten.toByteArray();
        assertOnlyDeviceIdChanged(original, rewritten);
        return new Result(Outcome.FILLED, rewrittenBytes);
    }

    /**
     * 断言除 device_id 外逐字段等值（含 payload bytes 与 unknown fields）：
     * 清空 device_id 后重新序列化，两次 bytes 必须逐字节相等。
     */
    static void assertOnlyDeviceIdChanged(Envelope.VehicleMessageEnvelope original,
                                          Envelope.VehicleMessageEnvelope rewritten) {
        byte[] base = original.toBuilder().clearDeviceId().build().toByteArray();
        byte[] after = rewritten.toBuilder().clearDeviceId().build().toByteArray();
        if (!Arrays.equals(base, after)) {
            throw new IllegalStateException(
                    "rvo downlink device_id rewrite must not change any other field");
        }
        if (!original.getPayload().equals(rewritten.getPayload())) {
            throw new IllegalStateException("rvo downlink payload bytes changed during rewrite");
        }
    }
}
