package io.debezium.connector.derby;

import java.util.Map;

import io.debezium.pipeline.spi.Partition;

record DerbyPartition(String server) implements Partition {
    @Override
    public Map<String, String> getSourcePartition() {
        return Map.of("server", server);
    }
}
