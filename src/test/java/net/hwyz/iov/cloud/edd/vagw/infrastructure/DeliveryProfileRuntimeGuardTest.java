package net.hwyz.iov.cloud.edd.vagw.infrastructure;

import com.fasterxml.jackson.databind.ObjectMapper;
import net.hwyz.iov.cloud.edd.vagw.config.VagwFotaTopicProperties;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.route.VehicleRouteCatalog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * delivery profile 运行时一致性门禁测试（EDD-VAGW-DSN-CR-022 §4.2 / US-037、US-039）。
 * <p>
 * 覆盖：registry 与实际 Topic 一致、stage 词表与 VAGW 常量一致、新 stage 开关只对已登记 stage 生效、
 * Topic 冲突／漂移一律 fail-closed。
 * </p>
 */
@DisplayName("DeliveryProfileRuntimeGuard 测试")
class DeliveryProfileRuntimeGuardTest {

    private VagwFotaTopicProperties fotaProperties;
    private VagwRvoProperties rvoProperties;
    private VehicleRouteCatalog routeCatalog;
    private ProtocolContractGuard contractGuard;

    @BeforeEach
    void setUp() {
        fotaProperties = new VagwFotaTopicProperties();
        rvoProperties = new VagwRvoProperties();
        routeCatalog = new VehicleRouteCatalog(fotaProperties, rvoProperties);
        contractGuard = new ProtocolContractGuard(new ObjectMapper(), 1);
        contractGuard.verify();
    }

    private DeliveryProfileRuntimeGuard guard() {
        DeliveryProfileRuntimeGuard g =
                new DeliveryProfileRuntimeGuard(contractGuard, routeCatalog, rvoProperties);
        g.verify();
        return g;
    }

    @Test
    @DisplayName("锁版 registry 与运行配置一致 → 通过；默认不启用新 stage")
    void happyPath() {
        DeliveryProfileRuntimeGuard g = guard();
        assertFalse(g.extendedStagesEnabled());
    }

    @Test
    @DisplayName("开启新 stage 且 registry 已登记 → 通过")
    void extendedStagesEnabledWithRegisteredStages() {
        rvoProperties.getDelivery().setExtendedStagesEnabled(true);
        assertTrue(guard().extendedStagesEnabled());
    }

    @Test
    @DisplayName("FOTA Topic 与 registry 不一致（如回退旧值）→ fail-closed")
    void fotaTopicDrift() {
        fotaProperties.setDeliveryTopic("iov.vagw.delivery.fota");
        routeCatalog = new VehicleRouteCatalog(fotaProperties, rvoProperties);
        assertThrows(IllegalStateException.class, this::guard);
    }

    @Test
    @DisplayName("RVO Topic 与 registry 不一致 → fail-closed")
    void rvoTopicDrift() {
        rvoProperties.setDeliveryTopic("vagw.rvo.delivery.legacy");
        assertThrows(IllegalStateException.class, this::guard);
    }

    @Test
    @DisplayName("新 stage 开关打开但 registry 未登记对应 stage → fail-closed")
    void extendedStagesWithoutRegistrySupport() {
        ProtocolContractGuard guarded = mock(ProtocolContractGuard.class);
        when(guarded.deliveryProfiles()).thenReturn(registry(Set.of("DOWNLINK_RECEIVED"),
                Set.of("DOWNLINK_RECEIVED")));
        rvoProperties.getDelivery().setExtendedStagesEnabled(true);

        DeliveryProfileRuntimeGuard g =
                new DeliveryProfileRuntimeGuard(guarded, routeCatalog, rvoProperties);
        assertThrows(IllegalStateException.class, g::verify);
    }

    @Test
    @DisplayName("registry rvo stage 词表漂移 → fail-closed")
    void rvoStageVocabularyDrift() {
        ProtocolContractGuard guarded = mock(ProtocolContractGuard.class);
        when(guarded.deliveryProfiles()).thenReturn(registry(Set.of(
                "DOWNLINK_RECEIVED", "WAKE_GATE", "SESSION_RECOVERY", "MQTT_PUBLISHED"),
                Set.of("DOWNLINK_RECEIVED")));

        DeliveryProfileRuntimeGuard g =
                new DeliveryProfileRuntimeGuard(guarded, routeCatalog, rvoProperties);
        assertThrows(IllegalStateException.class, g::verify);
    }

    private ProtocolContractGuard.DeliveryProfileRegistry registry(Set<String> allowedStages,
                                                                   Set<String> requiredIdStages) {
        Map<String, ProtocolContractGuard.DeliveryProfile> profiles = new LinkedHashMap<>();
        profiles.put("fota", new ProtocolContractGuard.DeliveryProfile(
                "vagw.fota.delivery", "PROTOBUF", "VIN", "VAGW", "IOV-OTA",
                new LinkedHashSet<>(List.of("DOWNLINK_RECEIVED", "MQTT_PUBLISHED")),
                Set.of(), Set.of(), Set.of(), true, "REQUIRED_NON_EMPTY"));
        profiles.put("rvo", new ProtocolContractGuard.DeliveryProfile(
                "vagw.rvo.delivery", "JSON", "VIN", "VAGW", "IOV-TSP",
                new LinkedHashSet<>(allowedStages), new LinkedHashSet<>(requiredIdStages),
                new LinkedHashSet<>(Set.of("WAKE_GATE", "SESSION_RECOVERY")),
                Set.of("gateway_trace_id"), false, ""));
        return new ProtocolContractGuard.DeliveryProfileRegistry(
                1, "vagw.v1.GatewayDeliveryStatus", profiles);
    }
}
