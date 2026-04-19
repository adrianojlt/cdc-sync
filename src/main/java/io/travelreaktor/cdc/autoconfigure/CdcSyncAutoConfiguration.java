package io.travelreaktor.cdc.autoconfigure;

import io.travelreaktor.cdc.configurations.CdcProperties;
import io.travelreaktor.cdc.configurations.CdcTransportConfiguration;
import io.travelreaktor.cdc.configurations.DebeziumConfig;
import io.travelreaktor.cdc.configurations.DebeziumConnectorConfig;
import io.travelreaktor.cdc.lifecycle.CdcStartupListener;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Configuration
@EnableConfigurationProperties({DebeziumConfig.class, CdcProperties.class})
@Import({
    DebeziumConnectorConfig.class,
    CdcTransportConfiguration.class,
    CdcStartupListener.class
})
public class CdcSyncAutoConfiguration {
}
