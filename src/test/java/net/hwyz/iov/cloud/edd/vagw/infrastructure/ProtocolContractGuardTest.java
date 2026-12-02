package net.hwyz.iov.cloud.edd.vagw.infrastructure;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import vehicle.common.v1.Envelope;
import vagw.v1.Delivery;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 协议契约启动门禁测试（EDD-VAGW-DSN-CR-006 §5/§8.3 + EDD-VAGW-DSN-CR-022 §4.1～§4.2）。
 * <p>
 * 覆盖：锁版 hash（common／proto-vagw／delivery profile registry）、delivery profile 结构、
 * 字段 1/2/8 的 {@code proto3_optional} 与 synthetic oneof、{@code hasOriginalMessageId()}、
 * absent 与显式 empty 的 wire 差异、旧 hash 反例。
 * </p>
 */
class ProtocolContractGuardTest {

    /** PAR-PROTO-DSN-CR-014 实测值 */
    private static final String DELIVERY_PROTO_SHA256 =
            "06625f9b85ca056efe29a30ef076bc5b61d641808d5d97283727f3d3fa84e161";
    private static final String DELIVERY_DESCRIPTOR_SHA256 =
            "e480c19407b5a95b405a16e34533b1c270bf4a374bb82e876f3dcac2d406af0d";
    private static final String DELIVERY_PROFILES_SHA256 =
            "aa8900336ed4313a6172af000a3b0e43008f005bd2efb947a2be86639a3f6c1d";
    /** CR-013 之前的旧值，必须被门禁拒绝 */
    private static final String RETIRED_DELIVERY_PROTO_SHA256 =
            "d954d4661bf9d284a367eb01117550154368c5c91e90466158d82b43724b76db";

    private static ProtocolContractGuard guard(int protocolMajor) {
        ProtocolContractGuard g = new ProtocolContractGuard(new ObjectMapper(), protocolMajor);
        g.verify(); // 读取真实 manifest/registry/jar 资源
        return g;
    }

    @Test
    void verify_withPublishedArtifacts_shouldPass() {
        ProtocolContractGuard g = guard(1);
        assertTrue(g.payloadTypes().contains("vehicle.fota.v1.TaskCheckRequest"));
        assertFalse(g.payloadTypes().contains("vehicle.ota.v1.Task"));
        assertEquals(1, g.protocolMajor());
        assertEquals("0.0.1-SNAPSHOT", g.parProtoRelease());
    }

    @Test
    @DisplayName("PAR-PROTO-DSN-CR-012：registry 精确登记 rvo 五个 payload_type（VAGW 不依赖 proto-rvo）")
    void verify_registryContainsExactRvoPayloadTypes() {
        ProtocolContractGuard g = guard(1);
        java.util.Set<String> rvoTypes = g.payloadTypes().stream()
                .filter(t -> t.startsWith("vehicle.rvo.v1."))
                .collect(java.util.stream.Collectors.toSet());
        assertEquals(java.util.Set.of(
                "vehicle.rvo.v1.RemoteOperationRequest",
                "vehicle.rvo.v1.RemoteOperationAck",
                "vehicle.rvo.v1.RemoteOperationProgress",
                "vehicle.rvo.v1.RemoteOperationResult",
                "vehicle.rvo.v1.VehicleStateReport"), rvoTypes,
                "rvo payload_type 必须与 PAR-PROTO registry 逐字一致，禁止通配/别名/反射回退");
    }

    @Test
    void verify_protocolMajorMismatch_shouldFailClosed() {
        assertThrows(IllegalStateException.class, () -> guard(2));
    }

    @Test
    void assertSha_drift_shouldFailClosed() {
        // 期望值与真实 DescriptorSet 不一致 → 启动失败
        assertThrows(IllegalStateException.class, () ->
                ProtocolContractGuard.assertSha("common",
                        ProtocolContractGuard.descriptorSetBytes(Envelope.getDescriptor()),
                        "0000000000000000000000000000000000000000000000000000000000000000"));
    }

    @Test
    void descriptorSetBytes_hash_shouldMatchRecordedManifest() {
        // 复现 PAR-PROTO 记录的 common/vagw DescriptorSet sha（防字段号/presence 漂移）
        assertEquals("4ba4c1470270b16a44f30ce3bfff2062a703c0c88ac56bf89925a810651bc200",
                ProtocolContractGuard.sha256(
                        ProtocolContractGuard.descriptorSetBytes(Envelope.getDescriptor())));
        assertEquals(DELIVERY_DESCRIPTOR_SHA256,
                ProtocolContractGuard.sha256(
                        ProtocolContractGuard.descriptorSetBytes(Delivery.getDescriptor())));
    }

    @Test
    @DisplayName("CR-022：锁版 proto-vagw source / descriptor / profile registry 三值一致")
    void verify_deliveryLockArtifactsMatchCr014() throws Exception {
        ProtocolContractGuard g = guard(1);
        assertEquals(DELIVERY_PROTO_SHA256, ProtocolContractGuard.sha256(
                readResource("vagw/v1/delivery.proto")));
        assertEquals(DELIVERY_DESCRIPTOR_SHA256, ProtocolContractGuard.sha256(
                ProtocolContractGuard.descriptorSetBytes(Delivery.getDescriptor())));
        assertEquals(DELIVERY_PROFILES_SHA256, ProtocolContractGuard.sha256(
                readResource("META-INF/vagw/vagw-delivery-profiles.json")));
        assertNotNull(g.deliveryProfiles());
    }

    @Test
    @DisplayName("CR-022：旧 delivery.proto hash 必须被拒绝（防回退到 CR-013 之前）")
    void verify_retiredDeliveryProtoHash_shouldFailClosed() {
        assertThrows(IllegalStateException.class, () ->
                ProtocolContractGuard.assertSha("proto-vagw proto",
                        readResourceUnchecked("vagw/v1/delivery.proto"),
                        RETIRED_DELIVERY_PROTO_SHA256));
    }

    @Test
    @DisplayName("CR-022：FOTA/RVO 双 profile Topic、stage、条件 presence 与 JSON 扩展精确")
    void verify_deliveryProfilesExact() {
        ProtocolContractGuard.DeliveryProfileRegistry registry = guard(1).deliveryProfiles();

        assertEquals(1, registry.schemaVersion());
        assertEquals("vagw.v1.GatewayDeliveryStatus", registry.semanticType());
        assertEquals(new LinkedHashSet<>(List.of("fota", "rvo")), registry.profiles().keySet());

        ProtocolContractGuard.DeliveryProfile fota = registry.profile("fota");
        assertEquals("vagw.fota.delivery", fota.topic(), "CR-014 修正后的 FOTA Topic");
        assertEquals("PROTOBUF", fota.encoding());
        assertEquals("VIN", fota.kafkaKey());
        assertEquals("VAGW", fota.producer());
        assertEquals("IOV-OTA", fota.consumer());
        assertEquals(new LinkedHashSet<>(List.of("DOWNLINK_RECEIVED", "MQTT_PUBLISHED")),
                fota.allowedStages());
        assertTrue(fota.originalMessageIdRequiredNonEmpty());
        assertEquals("REQUIRED_NON_EMPTY", fota.originalMessageIdRule());
        assertTrue(fota.jsonExtensions().isEmpty());

        ProtocolContractGuard.DeliveryProfile rvo = registry.profile("rvo");
        assertEquals("vagw.rvo.delivery", rvo.topic());
        assertEquals("JSON", rvo.encoding());
        assertEquals("VIN", rvo.kafkaKey());
        assertEquals("VAGW", rvo.producer());
        assertEquals("IOV-TSP", rvo.consumer());
        assertEquals(new LinkedHashSet<>(List.of(
                "DOWNLINK_RECEIVED", "WAKE_GATE", "SESSION_RECOVERY")), rvo.allowedStages());
        assertEquals(Set.of("DOWNLINK_RECEIVED"), rvo.requiredNonEmptyStages());
        assertEquals(new LinkedHashSet<>(List.of("WAKE_GATE", "SESSION_RECOVERY")),
                rvo.absentAllowedStages());
        assertEquals(Set.of("gateway_trace_id"), rvo.jsonExtensions());
    }

    @Test
    @DisplayName("CR-022：字段 1/2/8 为 proto3_optional；absent 与显式 empty 的 wire bytes 不同")
    void verify_deliveryFieldPresence() {
        var descriptor = Delivery.GatewayDeliveryStatus.getDescriptor();
        assertEquals(9, descriptor.getFields().size());
        for (int number : new int[]{1, 2, 8}) {
            var field = descriptor.findFieldByNumber(number);
            assertTrue(field.toProto().getProto3Optional(), "field #" + number + " must be proto3_optional");
            assertNotNull(field.getContainingOneof());
            assertTrue(field.getContainingOneof().isSynthetic(), "field #" + number + " needs synthetic oneof");
        }

        var absent = Delivery.GatewayDeliveryStatus.newBuilder().setVin("VIN").build();
        var empty = Delivery.GatewayDeliveryStatus.newBuilder().setVin("VIN")
                .setOriginalMessageId("").build();
        assertFalse(absent.hasOriginalMessageId());
        assertTrue(empty.hasOriginalMessageId());
        assertNotEquals(ProtocolContractGuard.sha256(absent.toByteArray()),
                ProtocolContractGuard.sha256(empty.toByteArray()));
    }

    @Test
    @DisplayName("CR-022：registry 尚未校验时不得读取（fail-closed）")
    void deliveryProfilesBeforeVerify_shouldFail() {
        ProtocolContractGuard g = new ProtocolContractGuard(new ObjectMapper(), 1);
        assertThrows(IllegalStateException.class, g::deliveryProfiles);
    }

    private static byte[] readResource(String path) throws Exception {
        try (var in = ProtocolContractGuardTest.class.getClassLoader().getResourceAsStream(path)) {
            assertNotNull(in, "classpath resource missing: " + path);
            return in.readAllBytes();
        }
    }

    private static byte[] readResourceUnchecked(String path) {
        try {
            return readResource(path);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
