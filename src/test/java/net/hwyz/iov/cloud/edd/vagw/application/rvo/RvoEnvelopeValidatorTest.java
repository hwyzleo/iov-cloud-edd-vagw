package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.ProtocolContractGuard;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import vehicle.common.v1.Envelope;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * rvo Envelope 校验器测试（EDD-VAGW-DSN-CR-021 §18.3 RVO profile / T021-15）。
 * <p>
 * 覆盖：service / protocol_version / payload_type 前缀 / 尺寸 / 过期、message_kind 不参与拒收、
 * 上行身份只复核不改写、下行 device_id 允许为空。
 * </p>
 */
@DisplayName("RvoEnvelopeValidator 测试")
class RvoEnvelopeValidatorTest {

    private VagwRvoProperties properties;
    private ProtocolContractGuard guard;
    private RvoEnvelopeValidator validator;

    @BeforeEach
    void setUp() {
        properties = new VagwRvoProperties();
        guard = mock(ProtocolContractGuard.class);
        // 单测基线：registry 未登记 rvo 类型时只走前缀 allowlist（精确校验由专门用例覆盖）
        when(guard.payloadTypes()).thenReturn(Set.of("vehicle.fota.v1.TaskCheckRequest"));
        validator = new RvoEnvelopeValidator(properties, guard);
    }

    static Envelope.VehicleMessageEnvelope.Builder base(Envelope.MessageKind kind) {
        return Envelope.VehicleMessageEnvelope.newBuilder()
                .setRequestId("RMT01JQ8Z3K4M5N6P7Q8R9S0T1U")
                .setTimestampMs(System.currentTimeMillis())
                .setProtocolVersion("rvo-v1")
                .setDeviceId("HSM0001")
                .setVin("LSGJA52U1NH000001")
                .setMessageId("MSG01JQ8Z3K4M5N6P7Q8R9S0T1U")
                // 上行基线使用上行方向类型（下行用 downlinkBase）
                .setPayloadType(RvoPayloadTypes.REMOTE_OPERATION_ACK)
                .setMessageKind(kind)
                .setService("vehicle.rvo")
                .setPayload(com.google.protobuf.ByteString.copyFrom(new byte[]{1, 2, 3}));
    }

    /** 下行基线：仅 RemoteOperationRequest 属于下行方向。 */
    static Envelope.VehicleMessageEnvelope.Builder downlinkBase(Envelope.MessageKind kind) {
        return base(kind).setPayloadType(RvoPayloadTypes.REMOTE_OPERATION_REQUEST);
    }

    private RvoEnvelopeValidator.Failure validateUp(Envelope.VehicleMessageEnvelope envelope) {
        return validator.validateUplink(envelope, envelope.toByteArray());
    }

    @Test
    @DisplayName("合法 rvo 上行通过")
    void validUplinkPasses() {
        assertNull(validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT).build()));
    }

    @Test
    @DisplayName("message_kind 不参与拒收：EVENT / REQUEST / RESPONSE / UNSPECIFIED 均放行（T021-15）")
    void messageKindNeverRejects() {
        for (Envelope.MessageKind kind : new Envelope.MessageKind[]{
                Envelope.MessageKind.MESSAGE_KIND_UNSPECIFIED,
                Envelope.MessageKind.MESSAGE_KIND_REQUEST,
                Envelope.MessageKind.MESSAGE_KIND_RESPONSE,
                Envelope.MessageKind.MESSAGE_KIND_EVENT}) {
            assertNull(validateUp(base(kind).build()), "kind 不应拒收: " + kind);
        }
        assertTrue(validator.observeMessageKind(
                base(Envelope.MessageKind.MESSAGE_KIND_REQUEST).build(), Envelope.MessageKind.MESSAGE_KIND_EVENT));
        assertFalse(validator.observeMessageKind(
                base(Envelope.MessageKind.MESSAGE_KIND_EVENT).build(), Envelope.MessageKind.MESSAGE_KIND_EVENT));
    }

    @Test
    @DisplayName("service 非 vehicle.rvo → CONTRACT_INVALID（804003 协议级）")
    void serviceMismatchRejected() {
        RvoEnvelopeValidator.Failure failure =
                validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT).setService("vehicle.fota").build());
        assertNotNull(failure);
        assertEquals(RvoEnvelopeValidator.Reason.CONTRACT_INVALID, failure.reason());
    }

    @Test
    @DisplayName("protocol_version 非 rvo-v1（精确匹配）→ CONTRACT_INVALID")
    void protocolVersionMismatchRejected() {
        assertNotNull(validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setProtocolVersion("rvo-v2").build()));
        assertNotNull(validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setProtocolVersion("rvo-v1.1").build()));
    }

    @Test
    @DisplayName("payload_type 超出 vehicle.rvo.v1. 前缀 → PAYLOAD_TYPE_DENIED")
    void payloadTypePrefixEnforced() {
        RvoEnvelopeValidator.Failure failure = validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setPayloadType("vehicle.fota.v1.TaskCheckRequest").build());
        assertNotNull(failure);
        assertEquals(RvoEnvelopeValidator.Reason.PAYLOAD_TYPE_DENIED, failure.reason());

        failure = validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setPayloadType("security.keyprov.v1.KeyProvisioningRequest").build());
        assertNotNull(failure);
        assertEquals(RvoEnvelopeValidator.Reason.PAYLOAD_TYPE_DENIED, failure.reason());
    }

    @Test
    @DisplayName("registry 已登记 rvo 类型时额外收紧（V-021-03 自动生效）")
    void registryTightenedWhenRvoTypesRegistered() {
        when(guard.payloadTypes()).thenReturn(Set.of(
                "vehicle.rvo.v1.RemoteOperationAck",
                "vehicle.rvo.v1.RemoteOperationProgress",
                "vehicle.rvo.v1.RemoteOperationRequest",
                "vehicle.rvo.v1.RemoteOperationResult",
                "vehicle.rvo.v1.VehicleStateReport"));
        // 已登记 → 通过
        assertNull(validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT).build()));
        // 未登记 → 拒绝
        RvoEnvelopeValidator.Failure failure = validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setPayloadType("vehicle.rvo.v1.NotRegistered").build());
        assertNotNull(failure);
        assertEquals(RvoEnvelopeValidator.Reason.PAYLOAD_TYPE_DENIED, failure.reason());
    }

    @Test
    @DisplayName("Envelope/payload 超限 → SIZE_EXCEEDED")
    void sizeEnforced() {
        properties.setMaxEnvelopeBytes(64);
        RvoEnvelopeValidator.Failure failure = validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT).build());
        assertNotNull(failure);
        assertEquals(RvoEnvelopeValidator.Reason.SIZE_EXCEEDED, failure.reason());

        properties.setMaxEnvelopeBytes(65_536);
        properties.setMaxPayloadBytes(2);
        failure = validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT).build());
        assertNotNull(failure);
        assertEquals(RvoEnvelopeValidator.Reason.SIZE_EXCEEDED, failure.reason());
    }

    @Test
    @DisplayName("expire_at_ms 已过期 → OPERATION_EXPIRED")
    void expiredRejected() {
        RvoEnvelopeValidator.Failure failure = validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setExpireAtMs(System.currentTimeMillis() - 1_000L).build());
        assertNotNull(failure);
        assertEquals(RvoEnvelopeValidator.Reason.OPERATION_EXPIRED, failure.reason());
    }

    @Test
    @DisplayName("上行必填 message_id / device_id / vin / payload 缺失 → CONTRACT_INVALID")
    void requiredFieldsEnforced() {
        assertNotNull(validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT).setMessageId("").build()));
        assertNotNull(validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT).setDeviceId("").build()));
        assertNotNull(validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT).setVin("").build()));
        assertNotNull(validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setPayload(com.google.protobuf.ByteString.EMPTY).build()));
    }

    @Test
    @DisplayName("上行身份只复核不改写：Topic device key ≠ device_id → DEVICE_MISMATCH")
    void uplinkIdentityMismatch() {
        assertNull(validator.validateUplinkIdentity("HSM0001", "HSM0001"));
        RvoEnvelopeValidator.Failure failure = validator.validateUplinkIdentity("HSM0001", "HSM0002");
        assertNotNull(failure);
        assertEquals(RvoEnvelopeValidator.Reason.DEVICE_MISMATCH, failure.reason());
        assertNotNull(validator.validateUplinkIdentity("", "HSM0001"));
    }

    @Test
    @DisplayName("下行 Kafka Key(VIN) 与 Envelope.vin 不一致 → DEVICE_MISMATCH")
    void downlinkVinKeyMismatch() {
        Envelope.VehicleMessageEnvelope envelope = downlinkBase(Envelope.MessageKind.MESSAGE_KIND_REQUEST).build();
        assertNull(validator.validateDownlink(envelope, envelope.toByteArray(), "LSGJA52U1NH000001"));
        assertNull(validator.validateDownlink(envelope, envelope.toByteArray(), "lsgja52u1nh000001"));
        RvoEnvelopeValidator.Failure failure =
                validator.validateDownlink(envelope, envelope.toByteArray(), "LSGJA52U1NH000002");
        assertNotNull(failure);
        assertEquals(RvoEnvelopeValidator.Reason.DEVICE_MISMATCH, failure.reason());
    }

    @Test
    @DisplayName("下行 device_id 允许为空（唯一可改写字段）")
    void downlinkDeviceIdMayBeEmpty() {
        Envelope.VehicleMessageEnvelope envelope = downlinkBase(Envelope.MessageKind.MESSAGE_KIND_REQUEST)
                .clearDeviceId().build();
        assertNull(validator.validateDownlink(envelope, envelope.toByteArray(), "LSGJA52U1NH000001"));
    }

    @Test
    @DisplayName("方向校验：上行只接受 Ack/Progress/Result/VehicleStateReport，Request → PAYLOAD_TYPE_DENIED")
    void uplinkRejectsDownlinkOnlyPayloadType() {
        RvoEnvelopeValidator.Failure failure = validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setPayloadType(RvoPayloadTypes.REMOTE_OPERATION_REQUEST).build());
        assertNotNull(failure);
        assertEquals(RvoEnvelopeValidator.Reason.PAYLOAD_TYPE_DENIED, failure.reason());

        for (String type : new String[]{RvoPayloadTypes.REMOTE_OPERATION_ACK,
                RvoPayloadTypes.REMOTE_OPERATION_PROGRESS,
                RvoPayloadTypes.REMOTE_OPERATION_RESULT,
                RvoPayloadTypes.VEHICLE_STATE_REPORT}) {
            assertNull(validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                    .setPayloadType(type).build()), "上行应放行: " + type);
        }
    }

    @Test
    @DisplayName("方向校验：下行只接受 Request，四类上行 payload_type → PAYLOAD_TYPE_DENIED")
    void downlinkRejectsUplinkOnlyPayloadType() {
        for (String type : new String[]{RvoPayloadTypes.REMOTE_OPERATION_ACK,
                RvoPayloadTypes.REMOTE_OPERATION_PROGRESS,
                RvoPayloadTypes.REMOTE_OPERATION_RESULT,
                RvoPayloadTypes.VEHICLE_STATE_REPORT}) {
            Envelope.VehicleMessageEnvelope envelope = downlinkBase(Envelope.MessageKind.MESSAGE_KIND_REQUEST)
                    .setPayloadType(type).build();
            RvoEnvelopeValidator.Failure failure =
                    validator.validateDownlink(envelope, envelope.toByteArray(), "LSGJA52U1NH000001");
            assertNotNull(failure, "下行应拒绝上行类型: " + type);
            assertEquals(RvoEnvelopeValidator.Reason.PAYLOAD_TYPE_DENIED, failure.reason());
        }
    }

    @Test
    @DisplayName("方向未知的新 rvo 类型不因方向提前拒绝（前向兼容，交由 registry 门禁裁定）")
    void unknownRvoTypeIsNotRejectedByDirection() {
        assertNull(validateUp(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setPayloadType("vehicle.rvo.v1.FutureMessage").build()));
    }
}
