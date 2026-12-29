package io.debezium.connector.derby;

import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.Task;

import io.debezium.config.Configuration;
import io.debezium.connector.common.RelationalBaseSourceConnector;

/** Streams changes of an Apache Derby database from a derbycdc agent running next to it. */
public class DerbyConnector extends RelationalBaseSourceConnector {

    private Map<String, String> properties;

    @Override
    public String version() {
        return Module.version();
    }

    @Override
    public void start(Map<String, String> props) {
        properties = Map.copyOf(props);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return DerbyConnectorTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        return List.of(properties); // one ordered log, so one task
    }

    @Override
    public void stop() {
    }

    @Override
    public ConfigDef config() {
        return DerbyConnectorConfig.configDef();
    }

    @Override
    protected Map<String, ConfigValue> validateAllFields(Configuration config) {
        return config.validate(DerbyConnectorConfig.ALL_FIELDS);
    }

    @Override
    protected void validateConnection(Map<String, ConfigValue> values, Configuration config) {
        try {
            new Agent(new DerbyConnectorConfig(config)).status();
        }
        catch (Exception e) {
            values.get(DerbyConnectorConfig.AGENT_URL.name()).addErrorMessage("Cannot use the derbycdc agent: " + e.getMessage());
        }
    }
}
