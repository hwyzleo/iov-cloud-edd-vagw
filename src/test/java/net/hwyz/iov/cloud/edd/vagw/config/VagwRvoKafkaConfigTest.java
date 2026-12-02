package net.hwyz.iov.cloud.edd.vagw.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

/**
 * rvo Kafka 容器工厂测试（EDD-VAGW-DSN-CR-021 §4.1 / §19.4）。
 * <p>
 * 下行与唤醒使用各自独立并发度：{@code vagw.rvo.downlink-concurrency} 与
 * {@code vagw.rvo.wake.consumer-concurrency}，不得相互覆盖。
 * </p>
 */
@DisplayName("VagwRvoKafkaConfig 测试")
class VagwRvoKafkaConfigTest {

    private final VagwRvoKafkaConfig config = new VagwRvoKafkaConfig();
    private final ConsumerFactory<String, byte[]> consumerFactory = mock(ConsumerFactory.class);

    @Test
    @DisplayName("下行与唤醒并发度各自独立取值")
    void downlinkAndWakeConcurrencyAreIndependent() {
        VagwRvoProperties properties = new VagwRvoProperties();
        properties.setDownlinkConcurrency(3);
        properties.getWake().setConsumerConcurrency(2);

        assertEquals(3, concurrencyOf(config.vagwRvoKafkaListenerContainerFactory(consumerFactory, properties)));
        assertEquals(2, concurrencyOf(config.vagwRvoWakeKafkaListenerContainerFactory(consumerFactory, properties)));
    }

    @Test
    @DisplayName("唤醒并发度非法（<=0）时退化为 1，不因配置错误停止消费")
    void wakeConcurrencyFallsBackToOne() {
        VagwRvoProperties properties = new VagwRvoProperties();
        properties.getWake().setConsumerConcurrency(0);

        assertEquals(1, concurrencyOf(config.vagwRvoWakeKafkaListenerContainerFactory(consumerFactory, properties)));
    }

    private int concurrencyOf(KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<String, byte[]>> factory) {
        ConcurrentMessageListenerContainer<String, byte[]> container = factory.createContainer("tsp.rvo.test");
        return container.getConcurrency();
    }
}
