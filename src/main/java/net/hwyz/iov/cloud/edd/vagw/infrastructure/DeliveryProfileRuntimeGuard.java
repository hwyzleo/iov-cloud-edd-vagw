package net.hwyz.iov.cloud.edd.vagw.infrastructure;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoDeliveryFacts;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.infrastructure.route.VehicleRouteCatalog;
import org.springframework.stereotype.Component;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * delivery profile 运行时一致性门禁（EDD-VAGW-DSN-CR-022 §4.2，US-037／US-039）。
 * <p>
 * {@link ProtocolContractGuard} 负责锁版与 registry 自身结构；本类只负责证明
 * <b>registry、运行配置与新 stage 开关三者一致</b>，防止「registry 已换版但配置仍指向旧 Topic」
 * 或「开关打开但 registry 未登记对应 stage」两类漂移。任一不一致启动失败。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DeliveryProfileRuntimeGuard {

    /** rvo profile 受控 stage（PAR-PROTO-DSN-CR-013 §4.2） */
    private static final Set<String> RVO_STAGES = new LinkedHashSet<>(List.of(
            RvoDeliveryFacts.STAGE_DOWNLINK_RECEIVED,
            RvoDeliveryFacts.STAGE_WAKE_GATE,
            RvoDeliveryFacts.STAGE_SESSION_RECOVERY));

    private final ProtocolContractGuard protocolContractGuard;
    private final VehicleRouteCatalog routeCatalog;
    private final VagwRvoProperties rvoProperties;

    @PostConstruct
    public void verify() {
        ProtocolContractGuard.DeliveryProfileRegistry registry = protocolContractGuard.deliveryProfiles();
        ProtocolContractGuard.DeliveryProfile fota = registry.profile("fota");
        ProtocolContractGuard.DeliveryProfile rvo = registry.profile("rvo");

        // 1. registry Topic 必须与运行时实际生产 Topic 一致（不迁移、不别名、不双写）
        assertValue("fota delivery topic", routeCatalog.kafkaDeliveryTopic(), fota.topic());
        assertValue("rvo delivery topic", rvoProperties.getDeliveryTopic(), rvo.topic());
        if (fota.topic().equals(rvo.topic())) {
            throw new IllegalStateException("fota and rvo delivery topics must differ");
        }

        // 2. registry stage 词表必须与 VAGW 使用的常量一致
        if (!fota.allowedStages().equals(new LinkedHashSet<>(List.of(
                ProtocolContractGuard.STAGE_FOTA_DOWNLINK_RECEIVED,
                ProtocolContractGuard.STAGE_FOTA_MQTT_PUBLISHED)))) {
            throw new IllegalStateException("fota profile stage vocabulary drift (actual "
                    + fota.allowedStages() + ")");
        }
        if (!rvo.allowedStages().equals(RVO_STAGES)) {
            throw new IllegalStateException("rvo profile stage vocabulary drift (actual "
                    + rvo.allowedStages() + "), VAGW supports " + RVO_STAGES);
        }

        // 3. 新 stage 开关只能对已登记 stage 生效
        if (rvoProperties.getDelivery().isExtendedStagesEnabled()) {
            for (String stage : List.of(RvoDeliveryFacts.STAGE_WAKE_GATE,
                    RvoDeliveryFacts.STAGE_SESSION_RECOVERY)) {
                if (!rvo.allowedStages().contains(stage)) {
                    throw new IllegalStateException("extended stages enabled but registry does not declare stage "
                            + stage + " (fail-closed)");
                }
            }
        }

        log.info("Delivery profile guard: ALL CHECKS PASSED (fota={}, rvo={}, extendedStagesEnabled={})",
                fota.topic(), rvo.topic(), rvoProperties.getDelivery().isExtendedStagesEnabled());
    }

    /**
     * 当前是否允许生产新 stage（{@code WAKE_GATE}／{@code SESSION_RECOVERY}）。
     * <p>默认关闭；关闭时必须回落到旧语义，不得改写 stage 或写空串。</p>
     */
    public boolean extendedStagesEnabled() {
        return rvoProperties.getDelivery().isExtendedStagesEnabled();
    }

    private static void assertValue(String label, String actual, String expected) {
        if (expected == null || !expected.equals(actual)) {
            throw new IllegalStateException("mismatch for [" + label + "]: expected=" + expected
                    + " actual=" + actual);
        }
    }
}
