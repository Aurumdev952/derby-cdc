package io.debezium.connector.derby;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.debezium.annotation.ConnectorSpecific;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.snapshot.spi.SnapshotQuery;

/** Debezium insists on a snapshot query; rows come from the agent, so there is none. */
@ConnectorSpecific(connector = DerbyConnector.class)
public class NoSnapshotQuery implements SnapshotQuery {
    @Override
    public String name() {
        return CommonConnectorConfig.SnapshotQueryMode.SELECT_ALL.getValue();
    }

    @Override
    public void configure(Map<String, ?> properties) {
    }

    @Override
    public Optional<String> snapshotQuery(String table, List<String> columns) {
        return Optional.empty();
    }
}
