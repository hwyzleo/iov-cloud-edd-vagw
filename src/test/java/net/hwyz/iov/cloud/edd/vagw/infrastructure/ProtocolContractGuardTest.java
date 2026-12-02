package net.hwyz.iov.cloud.edd.vagw.infrastructure;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import vehicle.common.v1.Envelope;
import vagw.v1.Delivery;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 协议契约启动门禁测试（EDD-VAGW-DSN-CR-006 §5/§8.3）。
 */
class ProtocolContractGuardTest {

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
        // 复现 PAR-PROTO 记录的 common/vagw DescriptorSet sha（防字段号漂移）
        assertEquals("4ba4c1470270b16a44f30ce3bfff2062a703c0c88ac56bf89925a810651bc200",
                ProtocolContractGuard.sha256(
                        ProtocolContractGuard.descriptorSetBytes(Envelope.getDescriptor())));
        assertEquals("556e3a3d3916e65ce03e392440911d5d01ae899d61777cd8a7b8e84679c913d7",
                ProtocolContractGuard.sha256(
                        ProtocolContractGuard.descriptorSetBytes(Delivery.getDescriptor())));
    }
}
