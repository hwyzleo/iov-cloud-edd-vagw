package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import vehicle.common.v1.Envelope;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;

/**
 * rvo 下行 device_id 改写器测试（EDD-VAGW-DSN-CR-021 D-021-03 / T021-04）。
 * <p>
 * 验证：空 → 填充 hsmUid；非空不一致 → MISMATCH 且不改写；改写后 payload bytes / payload_digest /
 * 其它字段逐一等值（仅 device_id 变化），unknown fields 保留。
 * </p>
 */
@DisplayName("RvoDeviceIdRewriter 测试")
class RvoDeviceIdRewriterTest {

    private Envelope.VehicleMessageEnvelope envelope(String deviceId) {
        return Envelope.VehicleMessageEnvelope.newBuilder()
                .setRequestId("RMT01JQ8Z3K4M5N6P7Q8R9S0T1U")
                .setTimestampMs(1_764_576_601_120L)
                .setProtocolVersion("rvo-v1")
                .setDeviceId(deviceId == null ? "" : deviceId)
                .setVin("LSGJA52U1NH000001")
                .setMessageId("MSG01JQ8Z3K4M5N6P7Q8R9S0T1U")
                .setPayloadType("vehicle.rvo.v1.RemoteOperationRequest")
                .setMessageKind(Envelope.MessageKind.MESSAGE_KIND_REQUEST)
                .setService("vehicle.rvo")
                .setCorrelationId("RMT01JQ8Z3K4M5N6P7Q8R9S0T1U")
                .setPayload(ByteString.copyFrom(new byte[]{7, 8, 9, 10}))
                .build();
    }

    @Test
    @DisplayName("device_id 为空 → 填充会话 hsmUid，且仅该字段变化")
    void fillsWhenEmpty() {
        Envelope.VehicleMessageEnvelope original = envelope(null);
        byte[] raw = original.toByteArray();

        RvoDeviceIdRewriter.Result result = RvoDeviceIdRewriter.rewrite(original, raw, "HSM0001");

        assertEquals(RvoDeviceIdRewriter.Outcome.FILLED, result.outcome());
        assertNotSame(raw, result.bytes());
        Envelope.VehicleMessageEnvelope rewritten;
        try {
            rewritten = Envelope.VehicleMessageEnvelope.parseFrom(result.bytes());
        } catch (Exception e) {
            fail("rewritten envelope must be parseable", e);
            return;
        }
        assertEquals("HSM0001", rewritten.getDeviceId());
        // payload bytes / digest / 其它字段逐一等值
        assertEquals(original.getPayload(), rewritten.getPayload());
        assertEquals(original.getPayload().hashCode(), rewritten.getPayload().hashCode());
        assertEquals(original.getMessageId(), rewritten.getMessageId());
        assertEquals(original.getCorrelationId(), rewritten.getCorrelationId());
        assertEquals(original.getPayloadType(), rewritten.getPayloadType());
        assertEquals(original.getProtocolVersion(), rewritten.getProtocolVersion());
        assertEquals(original.getExpireAtMs(), rewritten.getExpireAtMs());
        // 清空 device_id 后逐字节相等 → 证明只有 device_id 变化
        assertArrayEquals(
                original.toBuilder().clearDeviceId().build().toByteArray(),
                rewritten.toBuilder().clearDeviceId().build().toByteArray());
    }

    @Test
    @DisplayName("device_id 已等于 hsmUid → UNCHANGED，bytes 原样透传（不重序列化）")
    void unchangedWhenEqual() {
        Envelope.VehicleMessageEnvelope original = envelope("HSM0001");
        byte[] raw = original.toByteArray();

        RvoDeviceIdRewriter.Result result = RvoDeviceIdRewriter.rewrite(original, raw, "HSM0001");

        assertEquals(RvoDeviceIdRewriter.Outcome.UNCHANGED, result.outcome());
        assertSame(raw, result.bytes(), "未改写时必须原样转发（不重序列化）");
    }

    @Test
    @DisplayName("device_id 非空且不一致 → MISMATCH，绝不静默覆盖")
    void mismatchDoesNotOverwrite() {
        Envelope.VehicleMessageEnvelope original = envelope("HSM0002");
        byte[] raw = original.toByteArray();

        RvoDeviceIdRewriter.Result result = RvoDeviceIdRewriter.rewrite(original, raw, "HSM0001");

        assertEquals(RvoDeviceIdRewriter.Outcome.MISMATCH, result.outcome());
        assertSame(raw, result.bytes());
    }

    @Test
    @DisplayName("unknown fields 保留（含假想 signature/nonce 字段号，T021-22）")
    void unknownFieldsPreserved() throws Exception {
        // 构造带未知字段（字段号 900/901）的原始 bytes：先序列化 envelope，再拼接未知字段
        Envelope.VehicleMessageEnvelope original = envelope(null);
        byte[] known = original.toByteArray();
        byte[] unknownField1 = encodeVarintField(900, ByteString.copyFromUtf8("sig-x").toByteArray());
        byte[] unknownField2 = encodeVarintField(901, ByteString.copyFromUtf8("nonce-y").toByteArray());
        byte[] withUnknown = concat(known, unknownField1, unknownField2);

        Envelope.VehicleMessageEnvelope parsed = Envelope.VehicleMessageEnvelope.parseFrom(withUnknown);
        RvoDeviceIdRewriter.Result result = RvoDeviceIdRewriter.rewrite(parsed, withUnknown, "HSM0001");

        assertEquals(RvoDeviceIdRewriter.Outcome.FILLED, result.outcome());
        byte[] rewrittenUnknownPart = result.bytes();
        // unknown fields 仍在：清空 device_id 后与原始（清空 device_id）逐字节相等
        Envelope.VehicleMessageEnvelope rewritten = Envelope.VehicleMessageEnvelope.parseFrom(rewrittenUnknownPart);
        assertEquals("HSM0001", rewritten.getDeviceId());
        assertArrayEquals(
                parsed.toBuilder().clearDeviceId().build().toByteArray(),
                rewritten.toBuilder().clearDeviceId().build().toByteArray());
        assertTrue(result.bytes().length > withUnknown.length,
                "填充 device_id 后 bytes 应变长，unknown fields 未被剥离");
    }

    @Test
    @DisplayName("hsmUid 为空 → 拒绝改写（不允许产生空 device_id 的下行）")
    void blankHsmUidRejected() {
        Envelope.VehicleMessageEnvelope original = envelope(null);
        assertThrows(IllegalArgumentException.class,
                () -> RvoDeviceIdRewriter.rewrite(original, original.toByteArray(), " "));
    }

    // ---------- helpers ----------

    private static byte[] encodeVarintField(int fieldNumber, byte[] value) {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        writeVarint(out, (fieldNumber << 3) | 2);
        writeVarint(out, value.length);
        out.writeBytes(value);
        return out.toByteArray();
    }

    private static void writeVarint(java.io.ByteArrayOutputStream out, int value) {
        int v = value;
        while ((v & ~0x7F) != 0) {
            out.write((v & 0x7F) | 0x80);
            v >>>= 7;
        }
        out.write(v);
    }

    private static byte[] concat(byte[]... parts) {
        int length = Arrays.stream(parts).mapToInt(p -> p.length).sum();
        byte[] result = new byte[length];
        int offset = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, result, offset, part.length);
            offset += part.length;
        }
        return result;
    }
}
