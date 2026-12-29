package io.debezium.connector.derby;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;

import io.debezium.DebeziumException;
import io.debezium.bean.StandardBeanNames;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.Field;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.base.QueueProviderService;
import io.debezium.connector.common.BaseSourceTask;
import io.debezium.connector.common.CdcSourceTaskContext;
import io.debezium.connector.common.DebeziumHeaderProducer;
import io.debezium.document.DocumentReader;
import io.debezium.pipeline.ChangeEventSourceCoordinator;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.metrics.DefaultChangeEventSourceMetricsFactory;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.signal.SignalProcessor;
import io.debezium.pipeline.source.spi.ChangeEventSourceFactory;
import io.debezium.pipeline.source.spi.SnapshotChangeEventSource;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaFactory;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.spi.topic.TopicNamingStrategy;

public class DerbyConnectorTask extends BaseSourceTask<DerbyPartition, DerbyOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(DerbyConnectorTask.class);

    private DerbyConnectorConfig config;
    private CdcSourceTaskContext<DerbyConnectorConfig> context;
    private DerbySchema schema;
    private volatile ChangeEventQueue<DataChangeEvent> queue;
    private volatile ErrorHandler errorHandler;

    @Override
    public String version() {
        return Module.version();
    }

    @Override
    protected String connectorName() {
        return Module.name();
    }

    @Override
    public CdcSourceTaskContext<? extends CommonConnectorConfig> preStart(Configuration raw) {
        config = new DerbyConnectorConfig(raw);
        context = new CdcSourceTaskContext<>(raw, config, config.getCustomMetricTags());
        return context;
    }

    @Override
    protected ChangeEventSourceCoordinator<DerbyPartition, DerbyOffsetContext> start(Configuration raw) {
        final TopicNamingStrategy<TableId> topics = config.getTopicNamingStrategy(CommonConnectorConfig.TOPIC_NAMING_STRATEGY);
        final Agent agent = new Agent(config);
        final var services = config.getServiceRegistry();
        registerServiceProviders(services);
        schema = new DerbySchema(config, topics, services.tryGetService(CustomConverterRegistry.class), context);

        final Offsets<DerbyPartition, DerbyOffsetContext> offsets = getPreviousOffsets(
                () -> java.util.Set.of(new DerbyPartition(config.getLogicalName())), new DerbyOffsetContext.Loader(config));

        final var beans = config.getBeanRegistry();
        beans.add(StandardBeanNames.CONFIGURATION, raw);
        beans.add(StandardBeanNames.CONNECTOR_CONFIG, config);
        beans.add(StandardBeanNames.DATABASE_SCHEMA, schema);
        beans.add(StandardBeanNames.OFFSETS, offsets);
        beans.add(StandardBeanNames.CDC_SOURCE_TASK_CONTEXT, context);
        final SnapshotterService snapshotter = services.tryGetService(SnapshotterService.class);
        checkPosition(agent, offsets, snapshotter);

        queue = new ChangeEventQueue.Builder<DataChangeEvent>()
                .pollInterval(config.getPollInterval()).pollDispatchInterval(config.getPollDispatchInterval())
                .maxBatchSize(config.getMaxBatchSize()).maxQueueSize(config.getMaxQueueSize()).maxQueueSizeInBytes(config.getMaxQueueSizeInBytes())
                .loggingContextSupplier(() -> context.configureLoggingContext("derby-connector-task"))
                .queueProvider(services.tryGetService(QueueProviderService.class).getQueueProvider())
                .build();
        errorHandler = new ErrorHandler(DerbyConnector.class, config, queue, errorHandler);
        final Metadata metadata = new Metadata();
        final SignalProcessor<DerbyPartition, DerbyOffsetContext> signals = new SignalProcessor<>(DerbyConnector.class, config, Map.of(),
                getAvailableSignalChannels(), DocumentReader.defaultReader(), offsets);
        final EventDispatcher<DerbyPartition, TableId> dispatcher = new EventDispatcher<>(config, topics, schema, queue,
                config.getTableFilters().dataCollectionFilter(), DataChangeEvent::new, metadata, config.schemaNameAdjuster(), signals,
                services.tryGetService(DebeziumHeaderProducer.class));
        final NotificationService<DerbyPartition, DerbyOffsetContext> notifications = new NotificationService<>(getNotificationChannels(), config,
                SchemaFactory.get(), dispatcher::enqueueNotification);

        final ChangeEventSourceFactory<DerbyPartition, DerbyOffsetContext> sources = new ChangeEventSourceFactory<>() {
            @Override
            public SnapshotChangeEventSource<DerbyPartition, DerbyOffsetContext> getSnapshotChangeEventSource(
                                                                                                             SnapshotProgressListener<DerbyPartition> progress,
                                                                                                             NotificationService<DerbyPartition, DerbyOffsetContext> n) {
                return new DerbySnapshotSource(config, agent, schema, dispatcher, progress, n, snapshotter);
            }

            @Override
            public StreamingChangeEventSource<DerbyPartition, DerbyOffsetContext> getStreamingChangeEventSource() {
                return new DerbyStreamingSource(config, agent, schema, dispatcher, snapshotter);
            }
        };
        final ChangeEventSourceCoordinator<DerbyPartition, DerbyOffsetContext> coordinator = new ChangeEventSourceCoordinator<>(offsets, errorHandler,
                DerbyConnector.class, config, sources, new DefaultChangeEventSourceMetricsFactory<>(), dispatcher, schema, signals, notifications, snapshotter);
        coordinator.start(context, queue, metadata);
        return coordinator;
    }

    /** Find out before starting whether the agent still has everything after the stored offset. */
    private void checkPosition(Agent agent, Offsets<DerbyPartition, DerbyOffsetContext> offsets, SnapshotterService snapshotter) {
        final DerbyOffsetContext offset = offsets.getTheOnlyOffset();
        if (offset == null || offset.isInitialSnapshotRunning()) {
            return;
        }
        final long start;
        final long end;
        try {
            final JsonNode journal = agent.status().get("journal");
            start = journal.get("start").asLong();
            end = journal.get("end").asLong();
        }
        catch (IOException e) {
            LOGGER.warn("Cannot reach the agent yet: {}", e.getMessage());
            return; // streaming keeps retrying
        }
        if (offset.pos() >= start && offset.pos() <= end) {
            return;
        }
        final String why = "The agent has changes from " + start + " to " + end + ", but this connector stopped at " + offset.pos();
        if (!snapshotter.getSnapshotter().shouldSnapshotOnDataError()) {
            throw new DebeziumException(why + ". Set snapshot.mode=when_needed to copy the tables again.");
        }
        LOGGER.warn("{}; copying the tables again", why);
        offsets.resetOffset(offsets.getTheOnlyPartition());
    }

    @Override
    protected List<SourceRecord> doPoll() throws InterruptedException {
        return queue.poll().stream().map(DataChangeEvent::getRecord).toList();
    }

    @Override
    protected Optional<ErrorHandler> getErrorHandler() {
        return Optional.ofNullable(errorHandler);
    }

    @Override
    protected void doStop() {
        if (schema != null) {
            schema.close();
        }
    }

    @Override
    protected Iterable<Field> getAllConfigurationFields() {
        return DerbyConnectorConfig.ALL_FIELDS;
    }
}
