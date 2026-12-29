package io.debezium.connector.derby;

import io.debezium.connector.common.CdcSourceTaskContext;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchemaBuilder;
import io.debezium.spi.topic.TopicNamingStrategy;

/** Table definitions as the agent announces them in the stream, ahead of the rows that use them. */
final class DerbySchema extends RelationalDatabaseSchema {

    DerbySchema(DerbyConnectorConfig config, TopicNamingStrategy<TableId> topics, CustomConverterRegistry converters,
                CdcSourceTaskContext<DerbyConnectorConfig> context) {
        super(config, topics, config.getTableFilters().dataCollectionFilter(), config.getColumnFilter(),
                new TableSchemaBuilder(config.valueConverters(), null, config.schemaNameAdjuster(), converters, config.getSourceInfoStructMaker().schema(),
                        config.getFieldNamer(), false, config.getEventConvertingFailureHandlingMode()),
                false, config.getKeyMapper(), context);
    }

    boolean wants(TableId id) {
        return getTableFilter().isIncluded(id);
    }

    void drop(TableId id) {
        removeSchema(id);
        tables().removeTable(id);
    }
}
