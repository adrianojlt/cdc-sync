package io.travelreaktor.cdc.models;

import org.springframework.lang.Nullable;

public record CdcEvent(
    String operation,
    String collection,
    String documentId,
    @Nullable String before,
    @Nullable String after,
    boolean lastSnapshot
) { }
