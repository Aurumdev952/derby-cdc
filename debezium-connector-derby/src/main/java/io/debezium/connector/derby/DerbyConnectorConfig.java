package io.debezium.connector.derby;

import java.util.Optional;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.ConfigDefinition;
import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.jdbc.JdbcValueConverters;
import io.debezium.relational.ColumnFilterMode;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.TableId;

public class DerbyConnectorConfig extends RelationalDatabaseConnectorConfig {

    /** Names match the snapshotters that Debezium itself provides. */
    public enum SnapshotMode implements EnumeratedValue {
        INITIAL("initial"),
        WHEN_NEEDED("when_needed"),
        NO_DATA("no_data"),
        ALWAYS("always"),
        INITIAL_ONLY("initial_only");

        private final String value;

        SnapshotMode(String value) {
            this.value = value;
        }

        @Override
        public String getValue() {
            return value;
        }
    }

    public static final Field AGENT_URL = Field.create("derby.agent.url")
            .withDisplayName("Agent URL").withType(Type.STRING).withWidth(Width.LONG).withImportance(Importance.HIGH)
            .withValidation(Field::isRequired)
            .withDescription("Address of the derbycdc agent running next to the Derby database, for example http://derby-host:7432.");

    public static final Field AGENT_TOKEN = Field.create("derby.agent.token")
            .withDisplayName("Agent token").withType(Type.PASSWORD).withWidth(Width.MEDIUM).withImportance(Importance.HIGH)
            .withDescription("The token from the agent's [server] section.");

    public static final Field CONSUMER_NAME = Field.create("derby.agent.consumer")
            .withDisplayName("Consumer name").withType(Type.STRING).withWidth(Width.MEDIUM).withImportance(Importance.LOW)
            .withDescription("Name under which the agent keeps changes for this connector. Defaults to topic.prefix.");

    public static final Field SNAPSHOT_MODE = Field.create("snapshot.mode")
            .withDisplayName("Snapshot mode").withEnum(SnapshotMode.class, SnapshotMode.INITIAL)
            .withWidth(Width.SHORT).withImportance(Importance.LOW)
            .withDescription("initial: copy existing rows once, then stream. when_needed: also copy again if the agent no longer has the "
                    + "changes after the stored offset. no_data: stream new changes only. always: copy on every start. initial_only: copy and stop.");

    private static final ConfigDefinition CONFIG = RelationalDatabaseConnectorConfig.CONFIG_DEFINITION.edit()
            .name("Derby")
            .excluding(HOSTNAME, PORT, USER, PASSWORD, DATABASE_NAME, SNAPSHOT_LOCK_TIMEOUT_MS, SNAPSHOT_FETCH_SIZE, SNAPSHOT_MAX_THREADS)
            .group(Field.Group.CONNECTION, AGENT_URL, AGENT_TOKEN, CONSUMER_NAME)
            .group(Field.Group.CONNECTOR_SNAPSHOT, SNAPSHOT_MODE)
            .create();

    public static final Field.Set ALL_FIELDS = Field.setOf(CONFIG.all());

    static ConfigDef configDef() {
        return CONFIG.configDef();
    }

    public DerbyConnectorConfig(Configuration config) {
        super(config, id -> true, TableId::identifier, 0, ColumnFilterMode.SCHEMA, false);
    }

    String agentUrl() {
        return getConfig().getString(AGENT_URL).replaceAll("/+$", "");
    }

    String agentToken() {
        return getConfig().getString(AGENT_TOKEN);
    }

    String consumer() {
        final String name = getConfig().getString(CONSUMER_NAME);
        return name == null ? "debezium:" + getLogicalName() : name;
    }

    JdbcValueConverters valueConverters() {
        return new JdbcValueConverters(getDecimalMode(), getTemporalPrecisionMode(), java.time.ZoneOffset.UTC, null, null, binaryHandlingMode());
    }

    @Override
    public SnapshotMode getSnapshotMode() {
        return EnumeratedValue.parse(SnapshotMode.class, getConfig().getString(SNAPSHOT_MODE));
    }

    @Override
    public Optional<? extends EnumeratedValue> getSnapshotLockingMode() {
        return Optional.empty(); // the agent reads files and never locks
    }

    @Override
    protected SourceInfoStructMaker<?> getSourceInfoStructMaker(Version version) {
        final SourceInfoStructMaker<SourceInfo> maker = new SourceInfo.StructMaker();
        maker.init(Module.name(), Module.version(), this);
        return maker;
    }

    @Override
    public String getContextName() {
        return Module.contextName();
    }

    @Override
    public String getConnectorName() {
        return Module.name();
    }
}
