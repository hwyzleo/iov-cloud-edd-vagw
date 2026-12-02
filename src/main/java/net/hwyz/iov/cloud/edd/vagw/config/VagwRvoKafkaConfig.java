package net.hwyz.iov.cloud.edd.vagw.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

/**
 * rvo Kafka 消费容器配置（EDD-VAGW-DSN-CR-021 §4.1 / §18.3）。
 * <p>
 * 与 FOTA 容器工厂隔离：手动 ack，避免 rvo 流量挤占 FOTA 资源（R-021-06 独立 bulkhead）。
 * 下行与唤醒各自独立并发度： {@code vagw.rvo.downlink-concurrency} 与
 * {@code vagw.rvo.wake.consumer-concurrency}，互不覆盖（§4.1 / §19.4）。
 * </p>
 */
@Slf4j
@Configuration
@ConditionalOnProperty(prefix = "vagw.rvo", name = "enabled", havingValue = "true", matchIfMissing = true)
public class VagwRvoKafkaConfig {

    @Bean
    public KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<String, byte[]>>
    vagwRvoKafkaListenerContainerFactory(ConsumerFactory<String, byte[]> consumerFactory,
                                         VagwRvoProperties rvoProperties) {
        ConcurrentKafkaListenerContainerFactory<String, byte[]> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(Math.max(1, rvoProperties.getDownlinkConcurrency()));
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }

    /**
     * 唤醒请求消费者专用工厂（§19.4）：并发度独立于下行，避免改下行并发顺带放大唤醒并发。
     */
    @Bean
    public KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<String, byte[]>>
    vagwRvoWakeKafkaListenerContainerFactory(ConsumerFactory<String, byte[]> consumerFactory,
                                             VagwRvoProperties rvoProperties) {
        ConcurrentKafkaListenerContainerFactory<String, byte[]> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(Math.max(1, rvoProperties.getWake().getConsumerConcurrency()));
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }
}
