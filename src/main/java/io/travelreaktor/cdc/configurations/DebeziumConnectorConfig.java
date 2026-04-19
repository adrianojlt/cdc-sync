package io.travelreaktor.cdc.configurations;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.Assert;

@Slf4j
@Configuration
public class DebeziumConnectorConfig {

    private final DebeziumConfig debeziumConfig;

    public DebeziumConnectorConfig(DebeziumConfig debeziumConfig) {
        this.debeziumConfig = debeziumConfig;
    }

    @Bean
    public io.debezium.config.Configuration configuration() {
        Assert.hasText(debeziumConfig.databaseHostname(), "debezium.database-hostname is required");
        Assert.notNull(debeziumConfig.databasePort(), "debezium.database-port is required");
        Assert.hasText(debeziumConfig.databaseUser(), "debezium.database-user is required");
        Assert.hasText(debeziumConfig.databasePassword(), "debezium.database-password is required");

        io.debezium.config.Configuration config = io.debezium.config.Configuration.create()
                .with("name", debeziumConfig.connectorName())
                .with("topic.prefix", debeziumConfig.databaseServerName())
                .with("connector.class", "io.debezium.connector.mariadb.MariaDbConnector")
                .with("connector.adapter", "mariadb")
                .with("database.ssl.mode", debeziumConfig.databaseSslMode())
                .with("database.hostname", debeziumConfig.databaseHostname())
                .with("database.port", String.valueOf(debeziumConfig.databasePort()))
                .with("database.user", debeziumConfig.databaseUser())
                .with("database.password", debeziumConfig.databasePassword())
                .with("database.server.id", String.valueOf(debeziumConfig.databaseServerId()))
                .with("database.server.name", debeziumConfig.databaseServerName())
                .with("database.include.list", debeziumConfig.databaseIncludeList())
                .with("table.include.list", debeziumConfig.tableIncludeList())
                .with("snapshot.mode", debeziumConfig.snapshotMode())
                .with("snapshot.locking.mode", "none")
                .with("include.schema.changes", "false")
                .with("gtid.source.enabled", debeziumConfig.gtidSourceEnabled())
                .with("schema.history.internal", "io.debezium.storage.jdbc.history.JdbcSchemaHistory")
                .with("schema.history.internal.jdbc.url", debeziumConfig.schemaHistoryJdbcUrl())
                .with("schema.history.internal.jdbc.user", debeziumConfig.schemaHistoryJdbcUser())
                .with("schema.history.internal.jdbc.password", debeziumConfig.schemaHistoryJdbcPassword())
                .with("schema.history.internal.store.only.captured.tables.ddl", "true")
                .with("offset.storage", debeziumConfig.offsetStorage())
                .with("offset.storage.jdbc.offset.table.name", debeziumConfig.offsetStorageTableName())
                .with("offset.storage.jdbc.url", debeziumConfig.offsetStorageUrl())
                .with("offset.storage.jdbc.user", debeziumConfig.offsetStorageUser())
                .with("offset.storage.jdbc.password", debeziumConfig.offsetStoragePassword())
                .with("max.queue.size", String.valueOf(debeziumConfig.maxQueueSize()))
                .with("max.batch.size", String.valueOf(debeziumConfig.maxBatchSize()))
                .build();

        log.info("Debezium connector configured for database: {}", debeziumConfig.databaseIncludeList());

        return config;
    }
}
