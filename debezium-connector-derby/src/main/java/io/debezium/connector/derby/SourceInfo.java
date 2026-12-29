package io.debezium.connector.derby;

import java.time.Instant;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.AbstractSourceInfoStructMaker;
import io.debezium.connector.common.BaseSourceInfo;
import io.debezium.relational.TableId;

/** The {@code source} block of every event. */
final class SourceInfo extends BaseSourceInfo {

    static final String POS = "pos";
    static final String LSN = "lsn";
    static final String TX_ID = "txId";

    TableId table;
    Instant time;
    /** Position in the agent's change journal: unique and increasing. */
    long pos;
    /** Position of the commit in Derby's log (file number in the upper 32 bits), and Derby's transaction id. */
    long lsn;
    long txId;

    SourceInfo(DerbyConnectorConfig config) {
        super(config);
    }

    @Override
    protected Instant timestamp() {
        return time == null ? Instant.EPOCH : time;
    }

    @Override
    protected String database() {
        return "";
    }

    @Override
    protected String sequence() {
        return Long.toString(pos);
    }

    static final class StructMaker extends AbstractSourceInfoStructMaker<SourceInfo> {
        private Schema schema;

        @Override
        public void init(String connector, String version, CommonConnectorConfig config) {
            super.init(connector, version, config);
            schema = commonSchemaBuilder().name("io.debezium.connector.derby.Source")
                    .field(io.debezium.connector.AbstractSourceInfo.SCHEMA_NAME_KEY, Schema.OPTIONAL_STRING_SCHEMA)
                    .field(io.debezium.connector.AbstractSourceInfo.TABLE_NAME_KEY, Schema.OPTIONAL_STRING_SCHEMA)
                    .field(POS, Schema.INT64_SCHEMA)
                    .field(LSN, Schema.OPTIONAL_INT64_SCHEMA)
                    .field(TX_ID, Schema.OPTIONAL_INT64_SCHEMA)
                    .build();
        }

        @Override
        public Schema schema() {
            return schema;
        }

        @Override
        public Struct struct(SourceInfo s) {
            final Struct r = commonStruct(s).put(POS, s.pos);
            if (s.table != null) {
                r.put(SCHEMA_NAME_KEY, s.table.schema()).put(TABLE_NAME_KEY, s.table.table());
            }
            return s.lsn == 0 ? r : r.put(LSN, s.lsn).put(TX_ID, s.txId);
        }

        private static final String SCHEMA_NAME_KEY = io.debezium.connector.AbstractSourceInfo.SCHEMA_NAME_KEY;
        private static final String TABLE_NAME_KEY = io.debezium.connector.AbstractSourceInfo.TABLE_NAME_KEY;
    }
}
