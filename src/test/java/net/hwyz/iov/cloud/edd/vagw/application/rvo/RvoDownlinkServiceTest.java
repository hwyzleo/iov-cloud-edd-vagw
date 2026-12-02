package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import com.google.protobuf.ByteString;
import net.hwyz.iov.cloud.edd.vagw.adapter.kafka.RvoDeliveryFactProducer;
import net.hwyz.iov.cloud.edd.vagw.adapter.mqtt.VehicleMessageDownlinkPublisher;
import net.hwyz.iov.cloud.edd.vagw.application.DeliveryReason;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateStore;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.WakeAppService;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.ProtocolContractGuard;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.idempotency.VehicleBridgeInbox;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.kafka.EnvelopeDlqPublisher;
import net.hwyz.iov.cloud.edd.vagw.model.binding.BindingSource;
import net.hwyz.iov.cloud.edd.vagw.model.binding.VehicleAccessBinding;
import net.hwyz.iov.cloud.edd.vagw.service.BindingResolution;
import net.hwyz.iov.cloud.edd.vagw.service.BindingService;
import net.hwyz.iov.cloud.edd.vagw.service.SessionService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.eclipse.paho.client.mqttv3.MqttException;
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
import vagw.v1.Delivery;

import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * rvo 下行桥接服务测试（EDD-VAGW-DSN-CR-021 §5.2 / §18.3 / T021-04~T021-07 / T021-18）。
 * <p>
 * 覆盖：离线 → 投递事实 REJECTED + VEHICLE_OFFLINE（TSP 派生 OFFLINE）；Kafka Key=VIN 分区；
 * device_id 填充（仅该字段变化）；device_id 不一致拒绝；过期零 MQTT 调用；
 * 唤醒登记 → WAKE_NOT_SUPPORTED / WAKE_REJECTED（stage=WAKE_GATE）；结果未知 → OUTCOME_UNKNOWN。
 * </p>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
@DisplayName("RvoDownlinkService 测试")
class RvoDownlinkServiceTest {

    private static final String VIN = "LSGJA52U1NH000001";
    private static final String HSM = "HSM0001";

    @Mock
    private BindingService bindingService;
    @Mock
    private SessionService sessionService;
    @Mock
    private VehicleBridgeInbox bridgeInbox;
    @Mock
    private VehicleMessageDownlinkPublisher downlinkPublisher;
    @Mock
    private RvoDeliveryFactProducer deliveryFactProducer;
    @Mock
    private EnvelopeDlqPublisher dlqPublisher;
    @Mock
    private WakeAppService wakeAppService;
    @Mock
    private ProtocolContractGuard contractGuard;

    private VagwRvoProperties properties;
    private RvoDownlinkService service;

    @BeforeEach
    void setUp() {
        properties = new VagwRvoProperties();
        // CR-022：新 stage（WAKE_GATE／SESSION_RECOVERY）默认关闭；本类主用例验证开启后语义
        properties.getDelivery().setExtendedStagesEnabled(true);
        when(contractGuard.payloadTypes()).thenReturn(Set.of("vehicle.fota.v1.TaskCheckRequest"));
        RvoEnvelopeValidator validator = new RvoEnvelopeValidator(properties, contractGuard);
        service = new RvoDownlinkService(properties, validator, bindingService, sessionService,
                bridgeInbox, downlinkPublisher, deliveryFactProducer, dlqPublisher, wakeAppService,
                new RvoMetrics());
    }

    private Envelope.VehicleMessageEnvelope.Builder base(String messageId) {
        return Envelope.VehicleMessageEnvelope.newBuilder()
                .setRequestId("RMT01JQ8Z3K4M5N6P7Q8R9S0T1U")
                .setTimestampMs(System.currentTimeMillis())
                .setProtocolVersion("rvo-v1")
                .setDeviceId("")
                .setVin(VIN)
                .setMessageId(messageId)
                .setPayloadType("vehicle.rvo.v1.RemoteOperationRequest")
                .setMessageKind(Envelope.MessageKind.MESSAGE_KIND_REQUEST)
                .setService("vehicle.rvo")
                .setPayload(ByteString.copyFrom(new byte[]{5, 6, 7}));
    }

    private ConsumerRecord<String, byte[]> record(byte[] value) {
        return new ConsumerRecord<>(properties.getDownlinkTopic(), 2, 42L, VIN, value);
    }

    private void bindingResolved() {
        when(bindingService.resolveByVin(VIN)).thenReturn(BindingResolution.resolved(
                VehicleAccessBinding.builder().vin(VIN).hsmUid(HSM).source(BindingSource.VIAM_RESOLVE).build()));
    }

    private Delivery.GatewayDeliveryStatus capturedFact() {
        ArgumentCaptor<Delivery.GatewayDeliveryStatus> captor =
                ArgumentCaptor.forClass(Delivery.GatewayDeliveryStatus.class);
        verify(deliveryFactProducer, atLeastOnce()).produce(captor.capture(), eq(VIN));
        return captor.getValue();
    }

    @Test
    @DisplayName("离线且无唤醒登记 → 投递事实 OUTCOME_REJECTED + VEHICLE_OFFLINE（technicalStatus=OFFLINE）")
    void offlineProducesVehicleOfflineFact() throws Exception {
        bindingResolved();
        when(sessionService.isOnlineByDeviceSn(HSM)).thenReturn(false);
        when(wakeAppService.findPending(VIN)).thenReturn(Optional.empty());
        when(bridgeInbox.findFinal(VehicleBridgeInbox.Direction.RVO_DOWNLINK, "msg-dn-001"))
                .thenReturn(Optional.empty());

        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-001").build();
        assertTrue(service.processDownlink(record(envelope.toByteArray())));

        Delivery.GatewayDeliveryStatus fact = capturedFact();
        assertEquals(Delivery.Outcome.OUTCOME_REJECTED, fact.getOutcome());
        assertEquals("VEHICLE_OFFLINE", fact.getReason());
        assertEquals(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, fact.getStage());
        assertEquals(VIN, fact.getVin());
        assertEquals("msg-dn-001", fact.getOriginalMessageId());
        assertEquals("RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", fact.getCorrelationId());
        assertTrue(fact.getRetryable());
        assertEquals(RvoDeliveryFacts.TechnicalStatus.OFFLINE,
                RvoDeliveryFacts.technicalStatusOf(fact.getOutcome(), fact.getReason()));
        // 离线不得下发、不得缓存、不得重试业务指令
        verify(downlinkPublisher, never()).publish(anyString(), any());
        verify(dlqPublisher, never()).publish(anyString(), anyString(), any(), anyString());
    }

    @Test
    @DisplayName("唤醒登记 CHANNEL_NOT_CONFIGURED → WAKE_NOT_SUPPORTED（stage=WAKE_GATE，804018）")
    void offlineWithChannelNotConfiguredProducesWakeNotSupported() throws Exception {
        bindingResolved();
        when(sessionService.isOnlineByDeviceSn(HSM)).thenReturn(false);
        when(wakeAppService.findPending(VIN)).thenReturn(Optional.of(new RvoWakeStateStore.PendingWake(
                VIN, "RMT01JQ8Z3K4M5N6P7Q8R9S0T1U", "WAKE1", false, "NONE",
                "CHANNEL_NOT_CONFIGURED", System.currentTimeMillis() + 45_000L)));
        when(bridgeInbox.findFinal(any(), anyString())).thenReturn(Optional.empty());

        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-002").build();
        assertTrue(service.processDownlink(record(envelope.toByteArray())));

        Delivery.GatewayDeliveryStatus fact = capturedFact();
        assertEquals("WAKE_NOT_SUPPORTED", fact.getReason());
        assertEquals(RvoDeliveryFacts.STAGE_WAKE_GATE, fact.getStage());
        assertFalse(fact.getRetryable());
        assertFalse(fact.hasRetryAfterMs());
        verify(downlinkPublisher, never()).publish(anyString(), any());
    }

    @Test
    @DisplayName("CR-022：extended-stages 关闭（默认）时不得产 WAKE_GATE，回落 DOWNLINK_RECEIVED+VEHICLE_OFFLINE")
    void wakeGateSuppressedWhenExtendedStagesDisabled() throws Exception {
        properties.getDelivery().setExtendedStagesEnabled(false);
        bindingResolved();
        when(sessionService.isOnlineByDeviceSn(HSM)).thenReturn(false);
        when(wakeAppService.findPending(VIN)).thenReturn(Optional.of(new RvoWakeStateStore.PendingWake(
                VIN, "RMT1", "WAKE1", false, "NONE", "CHANNEL_NOT_CONFIGURED",
                System.currentTimeMillis() + 45_000L)));
        when(bridgeInbox.findFinal(any(), anyString())).thenReturn(Optional.empty());

        service.processDownlink(record(base("msg-dn-006").build().toByteArray()));

        Delivery.GatewayDeliveryStatus fact = capturedFact();
        assertEquals("VEHICLE_OFFLINE", fact.getReason());
        assertEquals(RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED, fact.getStage(),
                "关闭时回落到旧语义，不得改写 stage 到 WAKE_GATE");
        assertEquals(RvoDeliveryFacts.TechnicalStatus.OFFLINE,
                RvoDeliveryFacts.technicalStatusOf(fact.getOutcome(), fact.getReason()));
    }

    @Test
    @DisplayName("唤醒登记确定性拒绝 → WAKE_REJECTED（804019）")
    void offlineWithWakeRejected() throws Exception {
        bindingResolved();
        when(sessionService.isOnlineByDeviceSn(HSM)).thenReturn(false);
        when(wakeAppService.findPending(VIN)).thenReturn(Optional.of(new RvoWakeStateStore.PendingWake(
                VIN, "RMT1", "WAKE1", false, "NONE", "DEVICE_NOT_WAKEABLE",
                System.currentTimeMillis() + 45_000L)));
        when(bridgeInbox.findFinal(any(), anyString())).thenReturn(Optional.empty());

        service.processDownlink(record(base("msg-dn-003").build().toByteArray()));

        assertEquals("WAKE_REJECTED", capturedFact().getReason());
    }

    @Test
    @DisplayName("在线：device_id 为空 → 填充 hsmUid，且除 device_id 外逐字段等值；Key=VIN")
    void fillsDeviceIdOnPublish() throws Exception {
        bindingResolved();
        when(sessionService.isOnlineByDeviceSn(HSM)).thenReturn(true);
        when(bridgeInbox.findFinal(any(), anyString())).thenReturn(Optional.empty());

        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-004").build();
        assertTrue(service.processDownlink(record(envelope.toByteArray())));

        ArgumentCaptor<byte[]> bytesCaptor = ArgumentCaptor.forClass(byte[].class);
        verify(downlinkPublisher).publish(eq("vehicle/" + HSM + "/down/rvo"), bytesCaptor.capture());
        Envelope.VehicleMessageEnvelope published =
                Envelope.VehicleMessageEnvelope.parseFrom(bytesCaptor.getValue());
        assertEquals(HSM, published.getDeviceId());
        assertArrayEquals(envelope.toBuilder().clearDeviceId().build().toByteArray(),
                published.toBuilder().clearDeviceId().build().toByteArray());
        assertEquals(envelope.getPayload(), published.getPayload());

        Delivery.GatewayDeliveryStatus fact = capturedFact();
        assertEquals(Delivery.Outcome.OUTCOME_ACCEPTED, fact.getOutcome());
        assertEquals(VIN, fact.getVin());
        assertEquals(RvoDeliveryFacts.TechnicalStatus.ACCEPTED,
                RvoDeliveryFacts.technicalStatusOf(fact.getOutcome(), fact.getReason()));
        // 分区 Key 恒为 VIN（同 VIN 物理分区顺序）
        verify(bridgeInbox).recordFinal(any(VehicleBridgeInbox.InboxRecord.class));
    }

    @Test
    @DisplayName("device_id 非空且与 hsmUid 不一致 → DEVICE_MISMATCH，零 MQTT 调用")
    void deviceIdMismatchRejected() throws Exception {
        bindingResolved();
        when(sessionService.isOnlineByDeviceSn(HSM)).thenReturn(true);
        when(bridgeInbox.findFinal(any(), anyString())).thenReturn(Optional.empty());

        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-005").setDeviceId("HSM9999").build();
        service.processDownlink(record(envelope.toByteArray()));

        assertEquals("DEVICE_MISMATCH", capturedFact().getReason());
        verify(downlinkPublisher, never()).publish(anyString(), any());
    }

    @Test
    @DisplayName("Envelope 过期 → OPERATION_EXPIRED（804011），零 MQTT 调用（T021-05）")
    void expiredRejectedWithoutPublish() throws Exception {
        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-006")
                .setExpireAtMs(System.currentTimeMillis() - 1_000L).build();
        service.processDownlink(record(envelope.toByteArray()));

        assertEquals("OPERATION_EXPIRED", capturedFact().getReason());
        verify(downlinkPublisher, never()).publish(anyString(), any());
        verify(bindingService, never()).resolveByVin(anyString());
    }

    @Test
    @DisplayName("Kafka Key ≠ Envelope.vin → DEVICE_MISMATCH（不使用不一致的 vin 下发）")
    void kafkaKeyVinMismatch() throws Exception {
        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-007").setVin("LSGJA52U1NH000009").build();
        service.processDownlink(record(envelope.toByteArray()));

        assertEquals("DEVICE_MISMATCH", capturedFact().getReason());
        verify(downlinkPublisher, never()).publish(anyString(), any());
    }

    @Test
    @DisplayName("非 rvo service / payload_type 越界 → 下行 DLQ（不回 ACK 失败）")
    void contractInvalidToDlq() {
        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-008")
                .setPayloadType("vehicle.fota.v1.TaskCheckResponse").build();
        assertTrue(service.processDownlink(record(envelope.toByteArray())));

        verify(dlqPublisher).publish(eq("vagw.rvo.dlq.down"), eq(VIN), any(), anyString());
        verify(deliveryFactProducer, never()).produce(any(), anyString());
    }

    @Test
    @DisplayName("MQTT 发布确定失败 → MQTT_PUBLISH_FAILED（804012）")
    void publishFailedRejected() throws Exception {
        bindingResolved();
        when(sessionService.isOnlineByDeviceSn(HSM)).thenReturn(true);
        when(bridgeInbox.findFinal(any(), anyString())).thenReturn(Optional.empty());
        doThrow(new MqttException(MqttException.REASON_CODE_CLIENT_EXCEPTION))
                .when(downlinkPublisher).publish(anyString(), any());

        service.processDownlink(record(base("msg-dn-009").build().toByteArray()));

        assertEquals("MQTT_PUBLISH_FAILED", capturedFact().getReason());
    }

    @Test
    @DisplayName("已发出但结果未知 → OUTCOME_UNKNOWN（reason 省略，804023，绝不退化为 804007）（T021-07）")
    void publishUnknownProducesUnknownFact() throws Exception {
        bindingResolved();
        when(sessionService.isOnlineByDeviceSn(HSM)).thenReturn(true);
        when(bridgeInbox.findFinal(any(), anyString())).thenReturn(Optional.empty());
        doThrow(new IllegalStateException("puback timeout"))
                .when(downlinkPublisher).publish(anyString(), any());

        service.processDownlink(record(base("msg-dn-010").build().toByteArray()));

        Delivery.GatewayDeliveryStatus fact = capturedFact();
        assertEquals(Delivery.Outcome.OUTCOME_UNKNOWN, fact.getOutcome());
        assertTrue(fact.getReason().isEmpty(), "UNKNOWN 时 reason 必须留空");
        assertFalse(fact.getRetryable());
        assertFalse(fact.hasRetryAfterMs());
        assertEquals(RvoDeliveryFacts.TechnicalStatus.UNKNOWN,
                RvoDeliveryFacts.technicalStatusOf(fact.getOutcome(), null));
    }

    @Test
    @DisplayName("幂等：同 message_id + 同 digest → 跳过（不重复下发、不重复产事实）")
    void idempotentDuplicateSkipped() throws Exception {
        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-011").build();
        byte[] value = envelope.toByteArray();
        when(bridgeInbox.findFinal(VehicleBridgeInbox.Direction.RVO_DOWNLINK, "msg-dn-011"))
                .thenReturn(Optional.of(VehicleBridgeInbox.InboxRecord.builder()
                        .messageId("msg-dn-011")
                        .envelopeSha256(VehicleBridgeInbox.digestOf(value))
                        .state(VehicleBridgeInbox.State.ACCEPTED.name())
                        .build()));

        assertTrue(service.processDownlink(record(value)));
        verify(downlinkPublisher, never()).publish(anyString(), any());
        verify(deliveryFactProducer, never()).produce(any(), anyString());
    }

    @Test
    @DisplayName("幂等先于 TTL：已处理过的过期消息重投 → 跳过，不重产事实、不重复 DLQ")
    void inboxCheckPrecedesExpiryValidation() throws Exception {
        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-020")
                .setExpireAtMs(System.currentTimeMillis() - 1_000L).build();
        byte[] value = envelope.toByteArray();
        when(bridgeInbox.findFinal(VehicleBridgeInbox.Direction.RVO_DOWNLINK, "msg-dn-020"))
                .thenReturn(Optional.of(VehicleBridgeInbox.InboxRecord.builder()
                        .messageId("msg-dn-020")
                        .envelopeSha256(VehicleBridgeInbox.digestOf(value))
                        .state(VehicleBridgeInbox.State.ACCEPTED.name())
                        .build()));

        assertTrue(service.processDownlink(record(value)));

        verify(deliveryFactProducer, never()).produce(any(), anyString());
        verify(dlqPublisher, never()).publish(anyString(), anyString(), any(), anyString());
        verify(bindingService, never()).resolveByVin(anyString());
        verify(downlinkPublisher, never()).publish(anyString(), any());
    }

    @Test
    @DisplayName("契约非法 → DLQ 成功后落 DLQED 幂等记录（重投不再重复 DLQ）")
    void contractInvalidRecordsDlqInbox() {
        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-021")
                .setPayloadType("vehicle.fota.v1.TaskCheckResponse").build();

        assertTrue(service.processDownlink(record(envelope.toByteArray())));

        ArgumentCaptor<VehicleBridgeInbox.InboxRecord> captor =
                ArgumentCaptor.forClass(VehicleBridgeInbox.InboxRecord.class);
        verify(bridgeInbox).recordFinal(captor.capture());
        assertEquals(VehicleBridgeInbox.State.DLQED.name(), captor.getValue().getState());
        assertEquals("PAYLOAD_TYPE_DENIED", captor.getValue().getReason());
        assertEquals(VehicleBridgeInbox.Direction.RVO_DOWNLINK.name(), captor.getValue().getDirection());
    }

    @Test
    @DisplayName("DLQ 写失败 → 不落幂等记录且不提交 offset（重投可重试 DLQ，不丢消息）")
    void dlqFailureDoesNotRecordInbox() {
        Envelope.VehicleMessageEnvelope envelope = base("msg-dn-022")
                .setPayloadType("vehicle.fota.v1.TaskCheckResponse").build();
        doThrow(new RuntimeException("kafka down"))
                .when(dlqPublisher).publish(anyString(), anyString(), any(), anyString());

        assertFalse(service.processDownlink(record(envelope.toByteArray())));

        verify(bridgeInbox, never()).recordFinal(any(VehicleBridgeInbox.InboxRecord.class));
    }

    @Test
    @DisplayName("绑定解析失败 → VIN_UNBOUND / BINDING_* 技术拒绝")
    void bindingFailureRejected() throws Exception {
        when(bindingService.resolveByVin(VIN)).thenReturn(BindingResolution.unbound("VIN_UNBOUND"));
        when(bridgeInbox.findFinal(any(), anyString())).thenReturn(Optional.empty());

        service.processDownlink(record(base("msg-dn-012").build().toByteArray()));

        assertEquals(DeliveryReason.VIN_UNBOUND.name(), capturedFact().getReason());
        verify(downlinkPublisher, never()).publish(anyString(), any());
    }
}
