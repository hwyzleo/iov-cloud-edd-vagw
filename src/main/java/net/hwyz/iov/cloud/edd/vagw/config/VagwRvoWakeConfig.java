package net.hwyz.iov.cloud.edd.vagw.config;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.RvoMetrics;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.NotConfiguredWakeChannel;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.RvoWakeStateStore;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.WakeAppService;
import net.hwyz.iov.cloud.edd.vagw.application.rvo.wake.WakeChannelSpi;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Locale;
import java.util.function.LongSupplier;

/**
 * 唤醒装配（EDD-VAGW-DSN-CR-021 §5.3 / §18.6 启动校验 / S7）。
 * <p>
 * 通道 SPI 固化：默认 {@code NONE}（{@link NotConfiguredWakeChannel}），本期不实现任何真实唤醒通道；
 * {@code wake.enabled=true} 且 {@code adapter≠NONE} 但无实现 Bean → <b>启动 fail-fast</b>
 * （由 {@link RvoWakeChannelStartupGuard} 在上下文刷新期校验），绝不静默回退为「无限放行」。
 * </p>
 */
@Slf4j
@Configuration
@ConditionalOnProperty(prefix = "vagw.rvo", name = "enabled", havingValue = "true", matchIfMissing = true)
public class VagwRvoWakeConfig {

    /** 时钟（epoch millis），便于测试注入确定性时间 */
    @Bean
    public LongSupplier vagwEpochMillisClock() {
        return System::currentTimeMillis;
    }

    /** 默认未配置通道；存在其它 {@link WakeChannelSpi} 实现时不创建 */
    @Bean
    @ConditionalOnMissingBean(WakeChannelSpi.class)
    public WakeChannelSpi notConfiguredWakeChannel(VagwRvoProperties rvoProperties) {
        log.info("rvo wake channel NOT configured (adapter={}, enabled={}) → results are CHANNEL_NOT_CONFIGURED",
                rvoProperties.getWake().getAdapter(), rvoProperties.getWake().isEnabled());
        return new NotConfiguredWakeChannel(rvoProperties.getWake().isEnabled());
    }

    /** 启动校验：adapter 受控 + enabled 时必须有真实实现 Bean（fail-fast） */
    @Bean
    public RvoWakeChannelStartupGuard rvoWakeChannelStartupGuard(VagwRvoProperties rvoProperties,
                                                                ObjectProvider<WakeChannelSpi> channels) {
        return new RvoWakeChannelStartupGuard(rvoProperties, channels);
    }

    /** 唤醒受理应用服务 */
    @Bean
    public WakeAppService wakeAppService(VagwRvoProperties rvoProperties,
                                         RvoWakeStateStore stateStore,
                                         WakeChannelSpi wakeChannelSpi,
                                         RvoMetrics rvoMetrics,
                                         LongSupplier vagwEpochMillisClock) {
        return new WakeAppService(rvoProperties, stateStore, wakeChannelSpi, rvoMetrics, vagwEpochMillisClock);
    }

    /**
     * 唤醒通道启动守卫（S7）：配置非法或声明启用但无实现 → 启动失败，不留降级运行窗口。
     */
    @Slf4j
    public static class RvoWakeChannelStartupGuard {

        private final VagwRvoProperties rvoProperties;
        private final ObjectProvider<WakeChannelSpi> channels;

        RvoWakeChannelStartupGuard(VagwRvoProperties rvoProperties, ObjectProvider<WakeChannelSpi> channels) {
            this.rvoProperties = rvoProperties;
            this.channels = channels;
        }

        @PostConstruct
        void verify() {
            String adapter = rvoProperties.getWake().getAdapter() == null
                    ? "NONE" : rvoProperties.getWake().getAdapter().trim().toUpperCase(Locale.ROOT);
            if (!VagwRvoProperties.Wake.supportedAdapters().contains(adapter)) {
                throw new IllegalStateException("vagw.rvo.wake.adapter unsupported: " + adapter
                        + " (supported: " + VagwRvoProperties.Wake.supportedAdapters() + ")");
            }
            WakeChannelSpi implementation = channels.getIfAvailable();
            if (rvoProperties.getWake().isEnabled() && !"NONE".equals(adapter)) {
                if (implementation == null
                        || NotConfiguredWakeChannel.CHANNEL.equals(implementation.channel())) {
                    throw new IllegalStateException("vagw.rvo.wake.enabled=true with adapter=" + adapter
                            + " but no WakeChannelSpi implementation bean found (fail-fast)");
                }
                log.info("rvo wake channel enabled: adapter={}, impl={}", adapter, implementation.channel());
            } else {
                log.info("rvo wake channel is stub (adapter={}, enabled={}): results are CHANNEL_NOT_CONFIGURED",
                        adapter, rvoProperties.getWake().isEnabled());
            }
        }
    }
}
