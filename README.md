# cdc-sync — Standalone CDC Library

A destination-agnostic CDC library for Debezium → MongoDB/any-database migration patterns.

## What It Does

1. **Wraps Debezium** (direct, Redis, or Kafka transport)
2. **Detects snapshot completion** (3-layer: `snapshot=last` field, first non-READ event, configurable idle timeout)
3. **Dispatches events** to consumer-provided `CdcEventHandler` beans
4. **After snapshot:** calls `rebuildAll()` on all `DenormalizingHandler` beans
5. **Does NOT write to any database** — that is the consumer's responsibility

## Maven Dependency

```xml
<dependency>
    <groupId>io.travelreaktor</groupId>
    <artifactId>cdc-sync</artifactId>
    <version>1.0.0</version>
</dependency>
```

## Quick Start

### 1. Implement Handlers

Provide `@Service` beans:

```java
@Service
public class MyRawHandler implements CdcEventHandler {
    @Override
    public void handle(CdcEvent event) {
        // Store raw events to raw_<table> collections
    }
}

@Service
public class MyDenormalizer implements DenormalizingHandler {
    @Override
    public void handle(CdcEvent event) {
        // Process all CDC events (including during snapshot)
    }

    @Override
    public void rebuildAll(boolean dropFirst) {
        // Rebuild denormalized collections from raw_* after snapshot completes
    }
}
```

### 2. Configure application.yaml

```yaml
debezium:
  databaseHostname: localhost
  databasePort: 3306
  databaseUser: root
  databasePassword: secret
  databaseSslMode: REQUIRED
  databaseServerId: 1
  databaseServerName: dbserver1
  databaseIncludeList: mydb
  tableIncludeList: mydb.users,mydb.orders
  snapshotMode: initial
  schemaHistoryJdbcUrl: jdbc:mysql://localhost:3306
  schemaHistoryJdbcUser: root
  schemaHistoryJdbcPassword: secret
  offsetStorage: io.debezium.storage.jdbc.JdbcOffsetBackingStore
  offsetStorageTableName: offsets.test
  offsetStorageUrl: jdbc:mysql://localhost:3306
  offsetStorageUser: root
  offsetStoragePassword: secret
  maxQueueSize: 2048
  maxBatchSize: 2048
  connectorName: cdc-mariadb
  gtidSourceEnabled: false

# CDC Transport (direct | redis | kafka)
cdc:
  transport: direct    # or: redis, kafka
  topic: cdc-events
  drop-on-snapshot: true  # Drop collections on initial snapshot, or upsert on restart
  idle-timeout-seconds: 30  # Idle timeout for snapshot completion detection
  kafka-bootstrap-servers: localhost:9092  # Only for kafka transport
  kafka-consumer-group: cdc-consumer-group  # Only for kafka transport

# For Redis transport:
redis:
  stream:
    name: cdc-stream
    trim-max: 5000
  consumer:
    group: cdc-group
    name: cdc-consumer-1
```

### 3. No @EnableXxx Annotation Needed

The library auto-configures itself via Spring Boot's autoconfiguration mechanism:
- Picks up your `CdcEventHandler` and `DenormalizingHandler` beans
- Wires them automatically
- Starts the transport on `ApplicationReadyEvent`

## Core Classes

### Models
- **`CdcEvent`** — Immutable change event record
- **`Operations`** — Constants: READ, CREATE, UPDATE, DELETE
- **`FieldName`** — Field name constants for transport serialization

### Services
- **`CdcEventHandler`** — Interface: handle raw events
- **`DenormalizingHandler extends CdcEventHandler`** — Interface: handle events + rebuild callback

### Autoconfiguration
- **`CdcSyncAutoConfiguration`** — Entry point, registers all beans and enables configuration properties

### Configurations
- **`DebeziumConfig`** — Immutable record, properties bound from `debezium.*`
- **`CdcProperties`** — Immutable record, properties bound from `cdc.*`
- **`DebeziumConnectorConfig`** — Builds Debezium configuration bean
- **`CdcTransportConfiguration`** — Conditional beans (direct/redis/kafka)

### Lifecycle
- **`DirectCdcProcessor`** — Direct (same-JVM) transport implementation
- **`CdcStartupListener`** — Startup listener for broker-based transports
- **`SnapshotCompletionTracker`** — 3-layer snapshot detection and rebuild trigger

### Transport
- **`CdcProducer`** interface: `RedisCdcProducer`, `KafkaCdcProducer`
- **`CdcConsumer`** interface: `RedisCdcConsumer`, `KafkaCdcConsumer`

### Utils
- **`HandlerUtils`** — Debezium struct extraction, snapshot detection, JSON serialization
- **`DebeziumEventMapper`** — Maps Debezium `RecordChangeEvent` to `CdcEvent`

## How Snapshot Detection Works

Three layers (in order of preference):

1. **Debezium `snapshot=last` field** — Primary marker on the final snapshot row
2. **First non-READ event after snapshot rows** — Fallback when `snapshot=last` marker is never received
3. **Configurable idle timeout** — Safety net if DB is quiet after snapshot (default 30s, configurable via `cdc.idle-timeout-seconds`). Timer resets on each READ event, so it only fires after a period of silence following the last snapshot row.

Once triggered, `triggerRebuild()` is `synchronized` — fires exactly once.

## Transport Modes

### Direct (default)
- Same JVM, no broker
- Simplest, lowest latency
- Best for initial migration

```yaml
cdc.transport: direct
```

### Redis
- Uses Redis Streams for event queue
- Suitable for distributed scenarios
- Persists events (configurable trim, default 5000, via `redis.stream.trim-max`)

```yaml
cdc.transport: redis
redis:
  stream.name: cdc-stream
  stream.trim-max: 5000
  consumer.group: cdc-group
  consumer.name: cdc-consumer-1
```

### Kafka
- Uses Kafka topics
- Best for multi-consumer, high-throughput scenarios
- Events serialized as JSON

```yaml
cdc.transport: kafka
cdc.kafka-bootstrap-servers: localhost:9092
cdc.topic: cdc-events
cdc.kafka-consumer-group: cdc-consumer-group
cdc.drop-on-snapshot: true
cdc.idle-timeout-seconds: 30
```

## Requirements

- **JDK 17+** (compile target is Java 17)
- **Lombok 1.18.44+** (required for JDK 22+ compatibility)
- **Maven 3.6+**

## Building

```bash
mvn clean install
```

The library JAR is a standard Spring Boot autoconfiguration library (not a Boot application).
It includes `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` for auto-discovery.

## Notes

- **No MongoDB dependency** — consumer decides destination
- **No `MongoDbCdcEventHandler`** — consumer implements this
- **No `LookupCacheService`** — consumer provides denormalization logic
- **Destination-agnostic** — works with any database or data warehouse
- **Two-phase design**: raw events → denormalized collections (after snapshot)
- **Hardcoded Debezium settings**: `connector.class=MariaDbConnector`, `connector.adapter=mariadb`, `snapshot.locking.mode=none`, `include.schema.changes=false`, `schema.history.internal.store.only.captured.tables.ddl=true`. These cannot be overridden via configuration.
- **`databaseServerName`** maps to both `topic.prefix` and `database.server.name` in the Debezium connector config

---

