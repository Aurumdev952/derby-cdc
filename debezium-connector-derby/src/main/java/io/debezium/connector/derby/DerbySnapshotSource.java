package io.debezium.connector.derby;

import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.SnapshotRecord;
import io.debezium.connector.SnapshotType;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.signal.actions.snapshotting.SnapshotConfiguration;
import io.debezium.pipeline.source.AbstractSnapshotChangeEventSource;
import io.debezium.pipeline.source.SnapshottingTask;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.spi.SnapshotResult;
import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.relational.SnapshotChangeRecordEmitter;
import io.debezium.relational.TableId;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.util.Clock;

/** Copies the existing rows from the agent, which holds a consistent copy: Derby is not queried and nothing is locked. */
final class DerbySnapshotSource extends AbstractSnapshotChangeEventSource<DerbyPartition, DerbyOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(DerbySnapshotSource.class);

    private final DerbyConnectorConfig config;
    private final Agent agent;
    private final DerbySchema schema;
    private final EventDispatcher<DerbyPartition, TableId> dispatcher;
    private final SnapshotProgressListener<DerbyPartition> progress;
    private final SnapshotterService snapshotter;

    DerbySnapshotSource(DerbyConnectorConfig config, Agent agent, DerbySchema schema, EventDispatcher<DerbyPartition, TableId> dispatcher,
                        SnapshotProgressListener<DerbyPartition> progress, NotificationService<DerbyPartition, DerbyOffsetContext> notifications,
                        SnapshotterService snapshotter) {
        super(config, progress, notifications);
        this.config = config;
        this.agent = agent;
        this.schema = schema;
        this.dispatcher = dispatcher;
        this.progress = progress;
        this.snapshotter = snapshotter;
    }

    @Override
    public SnapshottingTask getSnapshottingTask(DerbyPartition partition, DerbyOffsetContext previous) {
        final boolean running = previous != null && previous.isInitialSnapshotRunning();
        final boolean data = snapshotter.getSnapshotter().shouldSnapshotData(previous != null, running);
        // Without an offset we need at least a position to start from, even if no rows are copied.
        return new SnapshottingTask(previous == null || running, data, config.getDataCollectionsToBeSnapshotted(), Map.of(), false);
    }

    @Override
    public SnapshottingTask getBlockingSnapshottingTask(DerbyPartition partition, DerbyOffsetContext previous, SnapshotConfiguration c) {
        return new SnapshottingTask(true, true, c.getDataCollections(), Map.of(), true);
    }

    @Override
    protected SnapshotContext<DerbyPartition, DerbyOffsetContext> prepare(DerbyPartition partition, boolean onDemand) {
        return new SnapshotContext<>(partition);
    }

    @Override
    protected SnapshotResult<DerbyOffsetContext> doExecute(ChangeEventSourceContext context, DerbyOffsetContext previous,
                                                           SnapshotContext<DerbyPartition, DerbyOffsetContext> ctx, SnapshottingTask task)
            throws Exception {
        if (!task.isOnDemand()) {
            final long end = agent.status().at("/journal/end").asLong();
            ctx.offset = new DerbyOffsetContext(config, end, SnapshotType.INITIAL, false, new TransactionContext());
        }
        final DerbyOffsetContext offset = ctx.offset;
        if (!task.snapshotData()) {
            LOGGER.info("Not copying existing rows; streaming starts at {}", offset.pos());
            offset.preSnapshotCompletion();
            offset.postSnapshotCompletion();
            dispatcher.alwaysDispatchHeartbeatEvent(ctx.partition, offset);
            return SnapshotResult.completed(offset);
        }
        final Set<Pattern> only = getDataCollectionPattern(task.getDataCollections());
        final Set<TableId> tables = determineDataCollectionsToBeSnapshotted(
                agent.tables().stream().map(t -> t.table().id()).filter(schema::wants).toList(), only).collect(Collectors.toSet());
        progress.monitoredDataCollectionsDetermined(ctx.partition, tables);
        if (tables.isEmpty()) {
            LOGGER.warn("No existing table matches the table filters");
        }
        final long streaming = offset.pos();
        offset.preSnapshotStart(task.isOnDemand());
        final var receiver = dispatcher.getSnapshotChangeEventReceiver();
        final long began = System.nanoTime();
        final Instant time = Clock.SYSTEM.currentTimeAsInstant();
        long total = 0;
        long rows = 0;
        TableId table = null;
        try (Agent.Stream stream = agent.snapshot(tables)) {
            for (;;) {
                final Agent.Line l = stream.next();
                final boolean end = "snapshot_end".equals(l.kind);
                if (end || "table".equals(l.kind)) {
                    if (table != null) {
                        LOGGER.info("Copied {} rows of {}", rows, table);
                        progress.dataCollectionSnapshotCompleted(ctx.partition, table, rows);
                    }
                    total += rows;
                    rows = 0;
                    table = null;
                    if (end) {
                        if (!task.isOnDemand()) {
                            offset.at(l.from);
                        }
                        break;
                    }
                    if (tables.contains(l.def.table().id())) {
                        table = l.def.table().id();
                        schema.refresh(l.def.table());
                    }
                }
                else if ("row".equals(l.kind) && table != null) {
                    if (!context.isRunning()) {
                        throw new InterruptedException("Interrupted while copying " + table);
                    }
                    offset.at(l.pos);
                    offset.event(table, time);
                    offset.markSnapshotRecord(SnapshotRecord.TRUE);
                    dispatcher.dispatchSnapshotEvent(ctx.partition, table,
                            new SnapshotChangeRecordEmitter<>(ctx.partition, offset, l.after, Clock.SYSTEM, config), receiver);
                    if (++rows % 10_000 == 0) {
                        progress.rowsScanned(ctx.partition, table, rows);
                    }
                }
            }
        }
        offset.markSnapshotRecord(SnapshotRecord.LAST);
        offset.preSnapshotCompletion();
        receiver.completeSnapshot();
        offset.postSnapshotCompletion();
        if (task.isOnDemand()) {
            offset.at(streaming); // changes since then are streamed again and bring the copied rows up to date
        }
        dispatcher.alwaysDispatchHeartbeatEvent(ctx.partition, offset);
        LOGGER.info("Copied {} rows of {} tables in {} ms", total, tables.size(), (System.nanoTime() - began) / 1_000_000);
        return SnapshotResult.completed(offset);
    }

}
