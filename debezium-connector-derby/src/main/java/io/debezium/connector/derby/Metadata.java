package io.debezium.connector.derby;

import java.time.Instant;
import java.util.Map;

import org.apache.kafka.connect.data.Struct;

import io.debezium.data.Envelope;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.spi.schema.DataCollectionId;

/** Metrics and transaction metadata, read back from the event's source block. */
final class Metadata implements EventMetadataProvider {

    static String transactionId(long lsn, long xid) {
        return (lsn >>> 32) + ":" + (lsn & 0xffffffffL) + ":" + xid;
    }

    private static Struct source(DataCollectionId id, Struct value) {
        return id == null || value == null ? null : value.getStruct(Envelope.FieldName.SOURCE);
    }

    @Override
    public Instant getEventTimestamp(DataCollectionId id, OffsetContext offset, Object key, Struct value) {
        final Struct s = source(id, value);
        return s == null ? null : Instant.ofEpochMilli(s.getInt64(SourceInfo.TIMESTAMP_KEY));
    }

    @Override
    public Map<String, String> getEventSourcePosition(DataCollectionId id, OffsetContext offset, Object key, Struct value) {
        final Struct s = source(id, value);
        return s == null ? null : Map.of(SourceInfo.POS, s.getInt64(SourceInfo.POS).toString());
    }

    @Override
    public String getTransactionId(DataCollectionId id, OffsetContext offset, Object key, Struct value) {
        final Struct s = source(id, value);
        return s == null || s.getInt64(SourceInfo.LSN) == null ? null : transactionId(s.getInt64(SourceInfo.LSN), s.getInt64(SourceInfo.TX_ID));
    }
}
