package io.debezium.connector.derby;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;

/** Client for the derbycdc agent's HTTP interface. */
final class Agent {

    /** The agent no longer has the changes after the requested position. */
    static final class PositionGone extends IOException {
        PositionGone(String m) {
            super(m);
        }
    }

    @FunctionalInterface
    private interface Decoder {
        Object read(JsonParser p) throws IOException;
    }

    record Def(int id, Table table, Decoder[] decoders) {
    }

    static final class Line {
        String kind;
        char op;
        Def def;
        long pos;
        /** With the end of a snapshot: where to continue, so that rows of an earlier, interrupted attempt get their deletes. */
        long from;
        long lsn;
        long xid;
        long ts;
        Object[] before;
        Object[] after;
    }

    private static final JsonFactory JSON = JsonFactory.builder()
            .streamReadConstraints(StreamReadConstraints.builder().maxStringLength(Integer.MAX_VALUE).build()).build();
    private static final ObjectMapper MAPPER = new ObjectMapper(JSON);

    private final String url;
    private final String token;
    private final String consumer;

    Agent(DerbyConnectorConfig config) {
        url = config.agentUrl();
        token = config.agentToken();
        consumer = config.consumer();
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }

    private HttpURLConnection open(String method, String path) throws IOException {
        final HttpURLConnection c = (HttpURLConnection) URI.create(url + path).toURL().openConnection();
        c.setRequestMethod(method);
        c.setConnectTimeout(10_000);
        c.setReadTimeout(60_000); // the agent sends something every second
        if (token != null && !token.isEmpty()) {
            c.setRequestProperty("Authorization", "Bearer " + token);
        }
        final int code = c.getResponseCode();
        if (code != 200) {
            final InputStream e = c.getErrorStream();
            final String m = "agent answered " + code + ": " + (e == null ? "" : new String(e.readAllBytes(), StandardCharsets.UTF_8));
            throw code == 410 ? new PositionGone(m) : new IOException(m);
        }
        return c;
    }

    JsonNode status() throws IOException {
        try (InputStream i = open("GET", "/v1/status").getInputStream()) {
            return MAPPER.readTree(i);
        }
    }

    Collection<Def> tables() throws IOException {
        final List<Def> r = new ArrayList<>();
        try (InputStream i = open("GET", "/v1/tables").getInputStream()) {
            MAPPER.readTree(i).forEach(t -> r.add(define(t)));
        }
        return r;
    }

    void acknowledge(long pos) throws IOException {
        try (InputStream i = open("POST", "/v1/ack?slot=" + enc(consumer) + "&pos=" + pos).getInputStream()) {
            i.readAllBytes();
        }
    }

    Stream snapshot(Collection<TableId> tables) throws IOException {
        // Names that contain the separator cannot be listed; then everything is sent and filtered here.
        final boolean list = !tables.isEmpty() && tables.stream().noneMatch(t -> t.identifier().contains(","));
        final String only = list ? "&tables=" + enc(String.join(",", tables.stream().map(t -> t.schema() + "." + t.table()).toList())) : "";
        return new Stream(open("GET", "/v1/stream?snapshot=always&slot=" + enc(consumer) + only));
    }

    Stream changes(long from) throws IOException {
        return new Stream(open("GET", "/v1/stream?slot=" + enc(consumer) + "&from=" + from));
    }

    /** One response, read line by line. Not thread safe, except for {@link #close()}. */
    static final class Stream implements AutoCloseable {
        private final HttpURLConnection connection;
        private final JsonParser p;
        private final Map<Integer, Def> defs = new HashMap<>();
        private final Line line = new Line();

        private Stream(HttpURLConnection c) throws IOException {
            connection = c;
            p = MAPPER.createParser(new BufferedInputStream(c.getInputStream(), 1 << 16));
        }

        /** The next line; the same object is reused. Fails if the agent stops sending. */
        Line next() throws IOException {
            if (p.nextToken() != JsonToken.START_OBJECT) {
                throw new IOException("the agent closed the stream");
            }
            line.def = null;
            line.before = line.after = null;
            String error = null;
            // The agent writes "k" first and "t" before the images, so one pass is enough.
            while (p.nextToken() == JsonToken.FIELD_NAME) {
                final String f = p.currentName();
                p.nextToken();
                switch (f) {
                    case "k" -> line.kind = p.getText();
                    case "op" -> line.op = p.getText().charAt(0);
                    case "t" -> line.def = defs.get(p.getIntValue());
                    case "pos" -> line.pos = p.getLongValue();
                    case "from" -> line.from = p.getLongValue();
                    case "lsn" -> line.lsn = p.getLongValue();
                    case "xid" -> line.xid = p.getLongValue();
                    case "ts" -> line.ts = p.getLongValue();
                    case "b" -> line.before = image();
                    case "a" -> line.after = image();
                    case "table" -> {
                        line.def = define(p.readValueAsTree());
                        defs.put(line.def.id(), line.def);
                    }
                    case "error" -> error = p.getText();
                    default -> p.skipChildren();
                }
            }
            if (error != null) {
                throw new IOException("agent: " + error);
            }
            return line;
        }

        private Object[] image() throws IOException {
            if (p.currentToken() == JsonToken.VALUE_NULL) {
                return null;
            }
            final Decoder[] d = line.def.decoders();
            final Object[] r = new Object[d.length];
            for (int i = 0; i < d.length; i++) {
                r[i] = p.nextToken() == JsonToken.VALUE_NULL ? null : d[i].read(p);
            }
            p.nextToken();
            return r;
        }

        @Override
        public void close() {
            connection.disconnect();
        }
    }

    private static Def define(JsonNode t) {
        final JsonNode columns = t.get("columns");
        final Decoder[] decoders = new Decoder[columns.size()];
        final var editor = Table.editor().tableId(new TableId(null, t.get("schema").asText(), t.get("name").asText()));
        for (int i = 0; i < decoders.length; i++) {
            final JsonNode c = columns.get(i);
            final String type = c.get("type").asText();
            final var column = Column.editor().name(c.get("name").asText()).type(type.toUpperCase().replace('_', ' ')).position(i + 1)
                    .optional(c.get("nullable").asBoolean());
            if (c.has("length")) {
                column.length(c.get("length").asInt());
            }
            final int jdbc;
            switch (type) {
                case "smallint" -> {
                    jdbc = Types.SMALLINT;
                    decoders[i] = JsonParser::getShortValue;
                }
                case "integer" -> {
                    jdbc = Types.INTEGER;
                    decoders[i] = JsonParser::getIntValue;
                }
                case "bigint" -> {
                    jdbc = Types.BIGINT;
                    decoders[i] = JsonParser::getLongValue;
                }
                case "real" -> {
                    jdbc = Types.REAL;
                    decoders[i] = p -> Float.parseFloat(p.getText());
                }
                case "double" -> {
                    jdbc = Types.DOUBLE;
                    decoders[i] = p -> Double.parseDouble(p.getText());
                }
                case "boolean" -> {
                    jdbc = Types.BOOLEAN;
                    decoders[i] = JsonParser::getBooleanValue;
                }
                case "decimal" -> {
                    jdbc = Types.DECIMAL;
                    column.length(c.get("precision").asInt()).scale(c.get("scale").asInt());
                    decoders[i] = p -> new BigDecimal(p.getText());
                }
                case "char", "varchar", "long_varchar", "clob", "xml" -> {
                    jdbc = Types.VARCHAR;
                    decoders[i] = JsonParser::getText;
                }
                case "binary", "varbinary", "long_varbinary", "blob", "udt" -> {
                    jdbc = Types.VARBINARY;
                    decoders[i] = JsonParser::getBinaryValue;
                }
                case "date" -> {
                    jdbc = Types.DATE;
                    decoders[i] = p -> LocalDate.parse(p.getText());
                }
                case "time" -> {
                    jdbc = Types.TIME;
                    column.length(0);
                    decoders[i] = p -> time(p.getText());
                }
                case "timestamp" -> {
                    jdbc = Types.TIMESTAMP;
                    // Microseconds: nanoseconds since 1970 overflow in 2262, and 9999-12-31 is a common "never".
                    column.length(6);
                    decoders[i] = p -> LocalDateTime.parse(p.getText().replace(' ', 'T'));
                }
                default -> throw new IllegalArgumentException("unknown column type " + type + "; is the agent newer than this connector?");
            }
            editor.addColumn(column.jdbcType(jdbc).create());
        }
        final List<String> key = new ArrayList<>();
        t.get("key").forEach(k -> key.add(columns.get(k.asInt()).get("name").asText()));
        return new Def(t.get("id").asInt(), editor.setPrimaryKeyNames(key).create(), decoders);
    }

    /** As a duration, because Derby accepts 24:00:00. */
    private static Duration time(String s) {
        return Duration.ofSeconds(Integer.parseInt(s, 0, 2, 10) * 3600L + Integer.parseInt(s, 3, 5, 10) * 60L + Integer.parseInt(s, 6, 8, 10));
    }
}
