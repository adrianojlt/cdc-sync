package io.travelreaktor.cdc.models;

/**
 * Field names used when serializing CdcEvent across transport layers
 * (e.g. Redis Streams, Kafka message headers).
 */
public final class FieldName {
    public static final String BEFORE = "before";
    public static final String AFTER = "after";
    public static final String OPERATION = "operation";
    public static final String COLLECTION = "collection";
    public static final String DOCUMENT_ID = "documentId";
    public static final String LAST_SNAPSHOT = "lastSnapshot";

    private FieldName() { }
}
