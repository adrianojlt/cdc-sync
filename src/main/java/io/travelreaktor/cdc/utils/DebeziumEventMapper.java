package io.travelreaktor.cdc.utils;

import io.debezium.data.Envelope;
import io.debezium.engine.RecordChangeEvent;
import io.travelreaktor.cdc.models.CdcEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

@Slf4j
public class DebeziumEventMapper {

    private DebeziumEventMapper() {
    }

    public static CdcEvent map(RecordChangeEvent<SourceRecord> debeziumEvent) {
        SourceRecord sourceRecord = debeziumEvent.record();
        log.debug("Received Debezium record: topic={}", sourceRecord.topic());

        Struct sourceRecordKey = (Struct) sourceRecord.key();
        Struct sourceRecordValue = (Struct) sourceRecord.value();

        if (sourceRecordValue == null) {
            log.debug("Skipping Tombstone event for {}", sourceRecordKey);
            return null;
        }

        var operation = Envelope.operationFor(sourceRecord);

        String collection = HandlerUtils.getCollection(sourceRecordValue);
        String documentId = HandlerUtils.getDocumentId(sourceRecordKey);

        if (operation == null) {
            log.error("No operation found in Debezium record");
            return null;
        }

        if (documentId == null) {
            log.error("No documentId found in Debezium record");
            return null;
        }

        String after = HandlerUtils.getData(sourceRecordValue, "after");
        String before = HandlerUtils.getData(sourceRecordValue, "before");

        if (HandlerUtils.isCreationOperation(operation) && after == null) {
            log.error("'after' field is required for {} operation", operation.name());
            return null;
        }

        boolean lastSnapshot = "last".equals(HandlerUtils.getSnapshotField(sourceRecordValue));

        return new CdcEvent(
                operation.name(),
                collection,
                documentId,
                before,
                after,
                lastSnapshot
        );
    }
}
