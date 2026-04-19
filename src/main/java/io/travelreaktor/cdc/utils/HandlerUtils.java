package io.travelreaktor.cdc.utils;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.data.Envelope;
import lombok.experimental.UtilityClass;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Utility functions for extracting and transforming data from Debezium source records.
 */
@UtilityClass
public class HandlerUtils {

    public static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /**
     * Extracts the document ID from the key struct.
     * Assumes the key has an "id" field.
     */
    public static String getDocumentId(Struct key) {
        Object idValue = key.get("id");
        if (idValue == null) {
            return null;
        }
        return idValue.toString().replaceAll("^\"|\"$", "");
    }

    /**
     * Parses a string ID into an Integer or Long (if numeric) or returns as String.
     */
    public static Object parseId(String id) {
        if (id == null) {
            return null;
        }

        try {
            long val = Long.parseLong(id);
            if (val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE) {
                return (int) val;
            }
            return val;
        } catch (NumberFormatException e) {
            return id;
        }
    }

    /**
     * Extracts the collection (table) name from the Debezium source record value.
     */
    public static String getCollection(Struct sourceRecordValue) {
        Struct source = (Struct) sourceRecordValue.get("source");

        String table = source.getString("table");
        if (table != null) {
            return table;
        }

        return source.getString("collection");
    }

    /**
     * Returns the Debezium snapshot field from the source struct.
     * Values: "true" (snapshot row), "last" (final snapshot row),
     * "false" (streaming row), or null if absent.
     */
    public static String getSnapshotField(Struct sourceRecordValue) {
        try {
            Struct source = (Struct) sourceRecordValue.get("source");
            if (source == null) {
                return null;
            }

            Field field = source.schema().field("snapshot");
            if (field == null) {
                return null;
            }

            Object value = source.get(field);
            return value != null ? String.valueOf(value) : null;
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * Extracts a Struct field from the source record and serializes it to JSON.
     * Walks the schema fields and builds a LinkedHashMap for Jackson serialization.
     */
    public static String getData(Struct sourceRecordValue, String field) {
        Object value = sourceRecordValue.get(field);

        if (value == null) {
            return null;
        }

        Struct inner = (Struct) value;
        Map<String, Object> map = new LinkedHashMap<>();

        for (Field f : inner.schema().fields()) {
            map.put(f.name(), inner.get(f));
        }

        try {
            return OBJECT_MAPPER.writeValueAsString(map);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize Struct field '" + field + "' to JSON", e);
        }
    }

    /**
     * Determines if the given operation represents a data creation
     * (CREATE, UPDATE, or READ from snapshot).
     */
    public static boolean isCreationOperation(Envelope.Operation operation) {
        return Envelope.Operation.CREATE.equals(operation)
                || Envelope.Operation.UPDATE.equals(operation)
                || Envelope.Operation.READ.equals(operation);
    }
}
