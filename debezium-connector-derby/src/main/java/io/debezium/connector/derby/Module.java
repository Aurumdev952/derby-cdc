package io.debezium.connector.derby;

import java.util.Properties;

import io.debezium.util.IoUtil;

final class Module {
    private static final Properties INFO = IoUtil.loadProperties(Module.class, "io/debezium/connector/derby/build.version");

    static String version() {
        return INFO.getProperty("version");
    }

    static String name() {
        return "derby";
    }

    static String contextName() {
        return "Derby_Server";
    }
}
