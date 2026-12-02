package net.hwyz.iov.cloud.edd.vagw.infrastructure.kafka;

import lombok.RequiredArgsConstructor;
import net.hwyz.iov.cloud.edd.vagw.config.VagwKafkaTopicProvisioningProperties;
import net.hwyz.iov.cloud.edd.vagw.config.VagwRvoProperties;
import net.hwyz.iov.cloud.edd.vagw.config.VagwSessionFactProperties;
import net.hwyz.iov.cloud.framework.kafka.topic.KafkaTopicDefinition;
import net.hwyz.iov.cloud.framework.kafka.topic.KafkaTopicDefinitionProvider;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * VAGW rvo / 会话事实 Producer Topic 定义提供者（EDD-VAGW-DSN-CR-021 §18.7 / §19.4）。
 * <p>
 * 声明 VAGW 作为 Producer 的 6 个 Topic：
 * {@code vagw.rvo.uplink}、{@code vagw.rvo.delivery}、{@code vagw.rvo.wake}、
 * {@code vagw.session.recovered}、{@code vagw.rvo.dlq.up}、{@code vagw.rvo.dlq.down}。
 * </p>
 * <p>
 * 外部生产者 Topic（{@code tsp.rvo.downlink} / {@code tsp.rvo.wake}）<b>不纳入</b> VAGW Catalog：
 * VAGW 仅消费，Topic 暂不存在时不得 fail-fast，等运维预创建并告警。
 * 分区/副本数默认继承 {@code vagw.kafka.topic-provisioning.*}（{@code vagw.rvo.partitions>0}
 * 时覆盖）；FOTA/device.online 声明不受影响（各自独立 provider）。
 * </p>
 */
@Component
@RequiredArgsConstructor
public class VagwRvoTopicDefinitionProvider implements KafkaTopicDefinitionProvider {

    private final VagwRvoProperties rvoProperties;
    private final VagwSessionFactProperties sessionFactProperties;
    private final VagwKafkaTopicProvisioningProperties provisioningProperties;

    @Override
    public Collection<KafkaTopicDefinition> topicDefinitions() {
        int partitions = rvoProperties.getPartitions() > 0
                ? rvoProperties.getPartitions() : provisioningProperties.getPartitions();
        short replicationFactor = rvoProperties.getReplicationFactor() > 0
                ? rvoProperties.getReplicationFactor() : provisioningProperties.getReplicationFactor();

        List<String> names = new ArrayList<>(List.of(
                rvoProperties.getUplinkTopic(),
                rvoProperties.getDeliveryTopic(),
                rvoProperties.getWake().getResultTopic(),
                rvoProperties.getUplinkDlqTopic(),
                rvoProperties.getDownlinkDlqTopic()));
        // 会话恢复事实：本期 publish-always=false（无消费者），仍纳入 Catalog 预创建（治理一致性）
        if (sessionFactProperties.isEnabled()) {
            names.add(sessionFactProperties.getTopic());
        }
        return names.stream()
                .distinct()
                .map(name -> new KafkaTopicDefinition(name, partitions, replicationFactor))
                .toList();
    }
}
