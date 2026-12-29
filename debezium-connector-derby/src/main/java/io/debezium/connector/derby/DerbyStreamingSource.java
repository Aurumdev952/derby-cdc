package io.debezium.connector.derby;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.data.Envelope.Operation;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.relational.RelationalChangeRecordEmitter;
import io.debezium.relational.TableId;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.util.Clock;

final class DerbyStreamingSource implements StreamingChangeEventSource<DerbyPartition, DerbyOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(DerbyStreamingSource.class);

    private final DerbyConnectorConfig config;
    private final Agent agent;
    private final DerbySchema schema;
    private final EventDispatcher<DerbyPartition, TableId> dispatcher;
    private final SnapshotterService snapshotter;
    private DerbyOffsetContext current;

    DerbyStreamingSource(DerbyConnectorConfig config, Agent agent, DerbySchema schema, EventDispatcher<DerbyPartition, TableId> dispatcher,
                         SnapshotterService snapshotter) {
        this.config = config;
        this.agent = agent;
        this.schema = schema;
        this.dispatcher = dispatcher;
        this.snapshotter = snapshotter;
    }

    @Override
    public void init(DerbyOffsetContext offset) {
        current = offset;
    }

    /** Snapshots requested by a signal start from here. */
    @Override
    public DerbyOffsetContext getOffsetContext() {
        return current;
    }

    @Override
    public void execute(ChangeEventSourceContext context, DerbyPartition partition, DerbyOffsetContext offset) throws InterruptedException {
        if (!snapshotter.getSnapshotter().shouldStream()) {
            LOGGER.info("Streaming is disabled by snapshot.mode");
            return;
        }
        long wait = 500;
        while (context.isRunning()) {
            final long began = System.nanoTime();
            try (Agent.Stream stream = agent.changes(offset.pos())) {
                LOGGER.info("Streaming changes from {}", offset.pos());
                follow(context, partition, offset, stream);
            }
            catch (Agent.PositionGone e) {
                throw new DebeziumException("The agent no longer has the changes after position " + offset.pos()
                        + " (the connector was away too long, or the agent's state was rebuilt). Restart with snapshot.mode=when_needed to copy the tables again.", e);
            }
            catch (IOException e) {
                if (System.nanoTime() - began > 30_000_000_000L) {
                    wait = 500;
                }
                LOGGER.warn("Lost the agent ({}); reconnecting from {} in {} ms", e.getMessage(), offset.pos(), wait);
                Thread.sleep(wait);
                wait = Math.min(wait * 2, 15_000);
            }
        }
    }

    private void follow(ChangeEventSourceContext context, DerbyPartition partition, DerbyOffsetContext offset, Agent.Stream stream)
            throws IOException, InterruptedException {
        long transaction = -1;
        while (context.isRunning()) {
            final Agent.Line l = stream.next();
            switch (l.kind) {
                case "table" -> schema.refresh(l.def.table());
                case "drop" -> schema.drop(l.def.table().id());
                case "row" -> {
                    final TableId table = l.def.table().id();
                    final Instant time = Instant.ofEpochMilli(l.ts);
                    offset.at(l);
                    if (!schema.wants(table)) {
                        dispatcher.dispatchFilteredEvent(partition, offset);
                        continue;
                    }
                    offset.event(table, time);
                    if (transaction != l.lsn) {
                        transaction = l.lsn;
                        dispatcher.dispatchTransactionStartedEvent(partition, Metadata.transactionId(l.lsn, l.xid), offset, time);
                    }
                    dispatcher.dispatchDataChangeEvent(partition, table, new Emitter(partition, offset, l, config));
                }
                case "commit" -> {
                    offset.at(l);
                    if (transaction == l.lsn) {
                        dispatcher.dispatchTransactionCommittedEvent(partition, offset, Instant.ofEpochMilli(l.ts));
                    }
                    transaction = -1;
                    dispatcher.dispatchHeartbeatEvent(partition, offset);
                }
                case "idle" -> {
                    offset.at(l.pos);
                    dispatcher.dispatchHeartbeatEvent(partition, offset);
                    if (context.isPaused()) {
                        LOGGER.info("Streaming paused for a requested snapshot");
                        context.streamingPaused();
                        context.waitSnapshotCompletion();
                        return; // reconnect: the connection may have timed out meanwhile
                    }
                }
                default -> throw new IOException("unexpected line " + l.kind);
            }
        }
    }

    /** Kafka Connect has stored this offset, so the agent may discard what precedes it. */
    @Override
    public void commitOffset(Map<String, ?> partition, Map<String, ?> offset) {
        if (offset.get(io.debezium.connector.AbstractSourceInfo.SNAPSHOT_KEY) == null && offset.get(SourceInfo.POS) instanceof Number pos) {
            try {
                agent.acknowledge(pos.longValue());
            }
            catch (IOException e) {
                LOGGER.warn("Could not acknowledge {}; the next offset commit will ({})", pos, e.getMessage());
            }
        }
    }

    private static final class Emitter extends RelationalChangeRecordEmitter<DerbyPartition> {
        private final Operation op;
        private final Object[] before;
        private final Object[] after;

        Emitter(DerbyPartition partition, DerbyOffsetContext offset, Agent.Line l, DerbyConnectorConfig config) {
            super(partition, offset, Clock.SYSTEM, config);
            op = switch (l.op) {
                case 'r' -> Operation.READ;
                case 'c' -> Operation.CREATE;
                case 'u' -> Operation.UPDATE;
                default -> Operation.DELETE;
            };
            before = l.before;
            after = l.after;
        }

        @Override
        public Operation getOperation() {
            return op;
        }

        @Override
        protected Object[] getOldColumnValues() {
            return before;
        }

        @Override
        protected Object[] getNewColumnValues() {
            return after;
        }
    }
}
