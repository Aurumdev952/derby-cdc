package io.debezium.connector.derby;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.connect.data.Schema;

import io.debezium.connector.AbstractSourceInfo;
import io.debezium.connector.SnapshotType;
import io.debezium.pipeline.CommonOffsetContext;
import io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotContext;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.relational.TableId;
import io.debezium.spi.schema.DataCollectionId;

final class DerbyOffsetContext extends CommonOffsetContext<SourceInfo> {

    private final TransactionContext transaction;

    DerbyOffsetContext(DerbyConnectorConfig config, long pos, SnapshotType snapshot, boolean snapshotCompleted, TransactionContext transaction) {
        super(new SourceInfo(config), snapshotCompleted);
        sourceInfo.pos = pos;
        this.transaction = transaction;
        if (snapshot != null && !snapshotCompleted) {
            setSnapshot(snapshot);
            markSnapshotRecord(io.debezium.connector.SnapshotRecord.TRUE);
        }
        else {
            postSnapshotCompletion();
        }
    }

    long pos() {
        return sourceInfo.pos;
    }

    void at(long pos) {
        sourceInfo.pos = pos;
    }

    void at(Agent.Line row) {
        sourceInfo.pos = row.pos;
        sourceInfo.lsn = row.lsn;
        sourceInfo.txId = row.xid;
    }

    @Override
    public Map<String, ?> getOffset() {
        final Map<String, Object> m = new HashMap<>();
        m.put(SourceInfo.POS, sourceInfo.pos);
        if (getSnapshot().isPresent()) {
            m.put(AbstractSourceInfo.SNAPSHOT_KEY, getSnapshot().get().toString());
            m.put(SNAPSHOT_COMPLETED_KEY, snapshotCompleted);
            return m;
        }
        return transaction.store(m);
    }

    @Override
    public Schema getSourceInfoSchema() {
        return sourceInfo.schema();
    }

    @Override
    public void event(DataCollectionId table, Instant time) {
        sourceInfo.table = (TableId) table;
        sourceInfo.time = time;
    }

    @Override
    public TransactionContext getTransactionContext() {
        return transaction;
    }

    @Override
    public IncrementalSnapshotContext<?> getIncrementalSnapshotContext() {
        return null;
    }

    static final class Loader implements OffsetContext.Loader<DerbyOffsetContext> {
        private final DerbyConnectorConfig config;

        Loader(DerbyConnectorConfig config) {
            this.config = config;
        }

        @Override
        public DerbyOffsetContext load(Map<String, ?> o) {
            final Object done = o.get(SNAPSHOT_COMPLETED_KEY);
            final boolean running = o.get(AbstractSourceInfo.SNAPSHOT_KEY) != null && !Boolean.TRUE.equals(done);
            return new DerbyOffsetContext(config, ((Number) o.get(SourceInfo.POS)).longValue(), running ? SnapshotType.INITIAL : null, !running,
                    TransactionContext.load(o));
        }
    }
}
