package net.hwyz.iov.cloud.edd.vagw.infrastructure.kafka;

import net.hwyz.iov.cloud.edd.vagw.config.VagwKafkaTopicProvisioningProperties;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.config.VagwSessionFactProperties;
import net.hwyz.iov.cloud.framework.kafka.topic.KafkaTopicDefinition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * rvo / 会话事实 Producer Topic 定义提供者测试（EDD-VAGW-DSN-CR-021 §18.7 / T021-20）。
 * <p>
 * 验证 VAGW 作为 Producer 的 6 个 Topic（vagw.rvo.uplink / vagw.rvo.delivery / vagw.rvo.wake /
 * vagw.session.recovered / vagw.rvo.dlq.up / vagw.rvo.dlq.down）全覆盖，
 * 且 <b>不</b>声明 IOV-TSP 生产的 tsp.rvo.downlink / tsp.rvo.wake（VAGW 仅消费）。
 * </p>
 */
@DisplayName("VagwRvoTopicDefinitionProvider 测试")
class VagwRvoTopicDefinitionProviderTest {

    private VagwRvoProperties rvoProperties;
    private VagwSessionFactProperties sessionFactProperties;
    private VagwKafkaTopicProvisioningProperties provisioningProperties;
    private VagwRvoTopicDefinitionProvider provider;

    @BeforeEach
    void setUp() {
        rvoProperties = new VagwRvoProperties();
        sessionFactProperties = new VagwSessionFactProperties();
        provisioningProperties = new VagwKafkaTopicProvisioningProperties();
        provisioningProperties.setPartitions(5);
        provisioningProperties.setReplicationFactor((short) 2);
        provider = new VagwRvoTopicDefinitionProvider(rvoProperties, sessionFactProperties, provisioningProperties);
    }

    private Set<String> declaredTopics() {
        Collection<KafkaTopicDefinition> definitions = provider.topicDefinitions();
        return definitions.stream().map(KafkaTopicDefinition::name).collect(Collectors.toSet());
    }

    @Test
    @DisplayName("声明 VAGW 生产的 6 个 rvo / 会话事实 Topic")
    void declaresAllProducerTopics() {
        Set<String> topics = declaredTopics();
        List<String> expected = List.of(
                "vagw.rvo.uplink",
                "vagw.rvo.delivery",
                "vagw.rvo.wake",
                "vagw.session.recovered",
                "vagw.rvo.dlq.up",
                "vagw.rvo.dlq.down");
        for (String topic : expected) {
            assertTrue(topics.contains(topic), "缺少 Producer Topic: " + topic);
        }
        assertEquals(6, topics.size());
    }

    @Test
    @DisplayName("不声明 IOV-TSP 生产的外部 Topic，且无旧名 iov.vagw.down.rvo")
    void doesNotDeclareExternalOrLegacyTopics() {
        Set<String> topics = declaredTopics();
        assertFalse(topics.contains("tsp.rvo.downlink"), "VAGW 仅消费 tsp.rvo.downlink");
        assertFalse(topics.contains("tsp.rvo.wake"), "VAGW 仅消费 tsp.rvo.wake");
        assertFalse(topics.contains("iov.vagw.down.rvo"), "旧 Topic 名已废止，不得声明/别名/双写");
        assertFalse(topics.contains("ota.fota"), "FOTA 下行 Topic 由 IOV-OTA 生产");
    }

    @Test
    @DisplayName("分区/副本数默认继承 topic-provisioning")
    void inheritsProvisioningDefaults() {
        for (KafkaTopicDefinition definition : provider.topicDefinitions()) {
            assertEquals(5, definition.partitions());
            assertEquals((short) 2, definition.replicationFactor());
        }
    }

    @Test
    @DisplayName("vagw.rvo.partitions/replication-factor 显式 >0 时覆盖继承值")
    void explicitPartitionsOverrideInherited() {
        rvoProperties.setPartitions(9);
        rvoProperties.setReplicationFactor((short) 3);

        for (KafkaTopicDefinition definition : provider.topicDefinitions()) {
            assertEquals(9, definition.partitions());
            assertEquals((short) 3, definition.replicationFactor());
        }
    }

    @Test
    @DisplayName("会话事实 enabled=false 时不声明 vagw.session.recovered（Topic 保留不删）")
    void sessionFactDisabledNotDeclared() {
        sessionFactProperties.setEnabled(false);
        assertFalse(declaredTopics().contains("vagw.session.recovered"));
        assertEquals(5, declaredTopics().size());
    }

    @Test
    @DisplayName("声明无重复")
    void noDuplicates() {
        Collection<KafkaTopicDefinition> definitions = provider.topicDefinitions();
        assertEquals(declaredTopics().size(), definitions.size());
    }
}
