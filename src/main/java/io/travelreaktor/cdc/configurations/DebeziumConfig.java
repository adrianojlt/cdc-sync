package io.travelreaktor.cdc.configurations;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "debezium")
public record DebeziumConfig(
    @NotBlank String databaseHostname,
    @NotNull Integer databasePort,
    @NotBlank String databaseUser,
    @NotBlank String databasePassword,
    String databaseSslMode,
    @NotNull Long databaseServerId,
    @NotBlank String databaseServerName,
    String databaseIncludeList,
    String tableIncludeList,
    String gtidSourceEnabled,
    String snapshotMode,
    String schemaHistoryJdbcUrl,
    String schemaHistoryJdbcUser,
    String schemaHistoryJdbcPassword,
    Integer maxQueueSize,
    Integer maxBatchSize,
    String offsetStorage,
    String offsetStorageTableName,
    String offsetStorageUrl,
    String offsetStorageUser,
    String offsetStoragePassword,
    String connectorName
) {
    public DebeziumConfig {
        if (connectorName == null) {
            connectorName = "cdc-mariadb";
        }
    }
}
