package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import com.google.protobuf.ByteString;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.ProtocolContractGuard;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.idempotency.VehicleBridgeInbox;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.kafka.EnvelopeDlqPublisher;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.kafka.EnvelopeKafkaProducer;
import net.hwyz.iov.cloud.edd.vagw.model.binding.BindingSource;
import net.hwyz.iov.cloud.edd.vagw.model.binding.VehicleAccessBinding;
import net.hwyz.iov.cloud.edd.vagw.service.BindingResolution;
import net.hwyz.iov.cloud.edd.vagw.service.BindingService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import vehicle.common.v1.Envelope;

import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * rvo 上行桥接服务测试（EDD-VAGW-DSN-CR-021 §5.1 / §18.3 / T021-02 / T021-19 / T021-22）。
 * <p>
 * 覆盖：bytes 逐字节相等（不解析 payload、不重写 device_id）、Key=VIN 单流、
 * message_kind 不参与拒收、payload_type 越界 → DLQ、unknown fields 逐字节保真。
 * </p>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
@DisplayName("RvoUplinkService 测试")
class RvoUplinkServiceTest {

    private static final String VIN = "LSGJA52U1NH000001";
    private static final String HSM = "HSM0001";

    @Mock
    private BindingService bindingService;
    @Mock
    private VehicleBridgeInbox bridgeInbox;
    @Mock
    private EnvelopeKafkaProducer kafkaProducer;
    @Mock
    private EnvelopeDlqPublisher dlqPublisher;
    @Mock
    private ProtocolContractGuard contractGuard;

    private VagwRvoProperties properties;
    private RvoUplinkService service;

    @BeforeEach
    void setUp() throws Exception {
        properties = new VagwRvoProperties();
        when(contractGuard.payloadTypes()).thenReturn(Set.of("vehicle.fota.v1.TaskCheckRequest"));
        RvoEnvelopeValidator validator = new RvoEnvelopeValidator(properties, contractGuard);
        service = new RvoUplinkService(properties, validator, bindingService, bridgeInbox,
                kafkaProducer, dlqPublisher, new RvoMetrics());
        when(bridgeInbox.findFinal(any(), anyString())).thenReturn(Optional.empty());
        when(kafkaProducer.sendUplink(anyString(), anyString(), any(), any(), anyString()))
                .thenReturn(new EnvelopeKafkaProducer.SendResult(1, 100L));
    }

    private Envelope.VehicleMessageEnvelope.Builder base(Envelope.MessageKind kind) {
        return Envelope.VehicleMessageEnvelope.newBuilder()
                .setRequestId("RMT01JQ8Z3K4M5N6P7Q8R9S0T1U")
                .setTimestampMs(System.currentTimeMillis())
                .setProtocolVersion("rvo-v1")
                .setDeviceId(HSM)
                .setVin(VIN)
                .setMessageId("MSG01JQ8Z3K4M5N6P7Q8R9S0T1U")
                .setPayloadType("vehicle.rvo.v1.RemoteOperationResult")
                .setMessageKind(kind)
                .setService("vehicle.rvo")
                .setPayload(ByteString.copyFrom(new byte[]{1, 2, 3, 4}));
    }

    private void bindingResolved() {
        when(bindingService.resolveForUplink(HSM, VIN)).thenReturn(BindingResolution.resolved(
                VehicleAccessBinding.builder().vin(VIN).hsmUid(HSM).source(BindingSource.VIAM_RESOLVE).build()));
    }

    @Test
    @DisplayName("上行 bytes 逐字节相等、Key=VIN、单流 Topic（T021-02/T021-19）")
    void uplinkForwardsOriginalBytes() throws Exception {
        bindingResolved();
        Envelope.VehicleMessageEnvelope envelope = base(Envelope.MessageKind.MESSAGE_KIND_EVENT).build();
        byte[] raw = envelope.toByteArray();

        assertTrue(service.processUpload(raw, HSM).ok());

        ArgumentCaptor<byte[]> captor = ArgumentCaptor.forClass(byte[].class);
        verify(kafkaProducer).sendUplink(eq("vagw.rvo.uplink"), eq(VIN), captor.capture(), any(), anyString());
        assertArrayEquals(raw, captor.getValue(), "上行 bytes 必须逐字节相等（不解析 payload、不改写 device_id）");
        verify(dlqPublisher, never()).publish(anyString(), anyString(), any(), anyString());
    }

    @Test
    @DisplayName("message_kind 任意取值均不拒收（EVENT / REQUEST / RESPONSE / UNSPECIFIED，T021-15）")
    void messageKindNeverRejects() {
        bindingResolved();
        for (Envelope.MessageKind kind : new Envelope.MessageKind[]{
                Envelope.MessageKind.MESSAGE_KIND_UNSPECIFIED,
                Envelope.MessageKind.MESSAGE_KIND_REQUEST,
                Envelope.MessageKind.MESSAGE_KIND_RESPONSE,
                Envelope.MessageKind.MESSAGE_KIND_EVENT}) {
            Envelope.VehicleMessageEnvelope envelope = base(kind)
                    .setMessageId("MSG-" + kind.name()).build();
            assertTrue(service.processUpload(envelope.toByteArray(), HSM).ok(), "kind 不应拒收: " + kind);
        }
    }

    @Test
    @DisplayName("payload_type 越界 → 上行 DLQ（804003 协议级），不生产上行")
    void payloadTypeDeniedToDlq() {
        Envelope.VehicleMessageEnvelope envelope = base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setPayloadType("vehicle.fota.v1.TaskCheckRequest").build();

        assertFalse(service.processUpload(envelope.toByteArray(), HSM).ok());

        verify(dlqPublisher).publish(eq("vagw.rvo.dlq.up"), eq(HSM), any(), anyString());
        verifyNoInteractions(kafkaProducer);
    }

    @Test
    @DisplayName("service / protocol_version 非法 → 上行 DLQ")
    void serviceAndProtocolDenied() {
        assertFalse(service.processUpload(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setService("vehicle.fota").build().toByteArray(), HSM).ok());
        assertFalse(service.processUpload(base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setProtocolVersion("rvo-v2").build().toByteArray(), HSM).ok());
        verify(dlqPublisher, times(2)).publish(eq("vagw.rvo.dlq.up"), eq(HSM), any(), anyString());
    }

    @Test
    @DisplayName("Topic device key ≠ device_id（接入身份）→ IDENTITY_MISMATCH + DLQ")
    void identityMismatchToDlq() {
        Envelope.VehicleMessageEnvelope envelope = base(Envelope.MessageKind.MESSAGE_KIND_EVENT)
                .setDeviceId("HSM9999").build();

        RvoUplinkService.UplinkResult result = service.processUpload(envelope.toByteArray(), HSM);

        assertFalse(result.ok());
        assertEquals("identity_mismatch", result.reason());
        verify(dlqPublisher).publish(eq("vagw.rvo.dlq.up"), eq(HSM), any(), anyString());
    }

    @Test
    @DisplayName("绑定解析失败 → 对应 reason 进 DLQ（复用 CR-020 细分）")
    void bindingFailureToDlq() {
        when(bindingService.resolveForUplink(HSM, VIN))
                .thenReturn(BindingResolution.unbound("VIN_UNBOUND"));
        Envelope.VehicleMessageEnvelope envelope = base(Envelope.MessageKind.MESSAGE_KIND_EVENT).build();

        assertFalse(service.processUpload(envelope.toByteArray(), HSM).ok());
        verify(dlqPublisher).publish(eq("vagw.rvo.dlq.up"), eq(HSM), any(), eq("vin_unbound"));
    }

    @Test
    @DisplayName("幂等：同 message_id + 同 digest → 跳过重复桥接")
    void duplicateSkipped() {
        bindingResolved();
        Envelope.VehicleMessageEnvelope envelope = base(Envelope.MessageKind.MESSAGE_KIND_EVENT).build();
        byte[] raw = envelope.toByteArray();
        when(bridgeInbox.findFinal(VehicleBridgeInbox.Direction.RVO_UPLINK, envelope.getMessageId()))
                .thenReturn(Optional.of(VehicleBridgeInbox.InboxRecord.builder()
                        .messageId(envelope.getMessageId())
                        .envelopeSha256(VehicleBridgeInbox.digestOf(raw))
                        .state(VehicleBridgeInbox.State.ACCEPTED.name())
                        .build()));

        assertTrue(service.processUpload(raw, HSM).ok());
        verifyNoInteractions(kafkaProducer);
    }

    @Test
    @DisplayName("Envelope 解析失败 → 上行 DLQ")
    void parseFailureToDlq() {
        assertFalse(service.processUpload(new byte[]{1, 2, 3}, HSM).ok());
        verify(dlqPublisher).publish(eq("vagw.rvo.dlq.up"), eq(HSM), any(), anyString());
    }
}
