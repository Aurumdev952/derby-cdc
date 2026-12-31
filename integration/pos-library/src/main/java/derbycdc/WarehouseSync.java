package derbycdc;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Properties;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

/**
 * Sends the columns listed in {@code warehouse-tables.properties} to the central warehouse.
 *
 * <p>The work happens in a separate small program that reads Derby's files. It opens no database connection and takes no
 * locks. It is unpacked from this JAR and it stops when this JVM stops, however that happens.
 */
public final class WarehouseSync {
    private static final System.Logger LOG = System.getLogger("warehouse-sync");
    private static final long MAX_LOG = 5 << 20;
    private static final int DISK_LOW = 75;
    private static Thread keeper;

    private WarehouseSync() {}

    /**
     * Call once, on the main computer only, after the database is open and migrated. Returns at once and never throws.
     *
     * @param database the folder that contains Derby's service.properties
     * @param url the gateway address, https://...
     * @param token this pharmacy's token
     */
    public static synchronized void start(Path database, String url, String token) {
        if (keeper != null) return;
        if (url == null || url.isBlank() || token == null || token.isBlank()) {
            LOG.log(System.Logger.Level.INFO, "not configured, so nothing is sent");
            return;
        }
        keeper = new Thread(() -> keepRunning(database.toAbsolutePath().normalize(), url.trim(), token.trim()), "warehouse-sync");
        keeper.setDaemon(true);
        keeper.start();
    }

    /** Stops sending. Nothing is lost: the next start continues from the same point. */
    public static synchronized void stop() {
        if (keeper != null) keeper.interrupt();
        keeper = null;
    }

    private static void keepRunning(Path database, String url, String token) {
        long wait = 5;
        while (true) {
            long began = System.nanoTime();
            Process p = null;
            try {
                p = launch(database, url, token);
                int code = p.waitFor();
                LOG.log(System.Logger.Level.WARNING, "stopped with code " + code + "; see agent.log in " + stateDir(database));
                if (code == DISK_LOW) { // started again, it gives back its disk space and waits
                    TimeUnit.SECONDS.sleep(1);
                    continue;
                }
            } catch (InterruptedException e) {
                p.destroy();
                return;
            } catch (Throwable e) { // the POS must keep working whatever goes wrong here
                LOG.log(System.Logger.Level.WARNING, "could not start: " + e);
            }
            wait = System.nanoTime() - began > TimeUnit.MINUTES.toNanos(10) ? 5 : Math.min(wait * 2, 300);
            try {
                TimeUnit.SECONDS.sleep(wait);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    /** Beside the database: the agent must be on the same disk to keep Derby's log files until they are read. */
    private static Path stateDir(Path database) {
        return database.resolveSibling(database.getFileName() + ".warehouse-sync");
    }

    private static Process launch(Path database, String url, String token) throws Exception {
        Path dir = Files.createDirectories(stateDir(database));
        Path program = unpack(dir);
        Path config = dir.resolve("agent.toml");
        String text = config(database, dir, url);
        if (!Files.exists(config) || !Files.readString(config).equals(text)) Files.writeString(config, text); // the disk may be full
        Path log = dir.resolve("agent.log");
        if (Files.exists(log) && Files.size(log) > MAX_LOG) Files.move(log, dir.resolve("agent.old.log"), StandardCopyOption.REPLACE_EXISTING);
        ProcessBuilder b = new ProcessBuilder(program.toString(), "embedded", config.toString());
        b.environment().put("DERBYCDC_TOKEN", token); // not in the file, nor visible in the process list
        b.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
        return b.start(); // its input stays open until this JVM ends, which is how it knows to stop
    }

    private static Path unpack(Path dir) throws Exception {
        String system = System.getProperty("os.name");
        boolean windows = system.startsWith("Windows");
        String arch = switch (System.getProperty("os.arch").toLowerCase(Locale.ROOT)) {
            case "amd64", "x86_64" -> "x86_64";
            case "aarch64", "arm64" -> "aarch64";
            default -> null;
        };
        if (arch == null || !windows && !system.equals("Linux")) throw new IOException("no agent for " + system + " on " + System.getProperty("os.arch"));
        String name = windows ? "derbycdc-windows-" + arch + ".exe" : "derbycdc-linux-" + arch;
        byte[] want;
        try (InputStream in = WarehouseSync.class.getResourceAsStream("/derbycdc/" + name)) {
            if (in == null) throw new IOException(name + " is missing from the JAR");
            want = in.readAllBytes();
        }
        String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(want), 0, 6);
        Path to = dir.resolve("agent-" + hash + (windows ? ".exe" : ""));
        if (!Files.exists(to) || !Arrays.equals(Files.readAllBytes(to), want)) {
            Path part = Files.write(dir.resolve("agent.new"), want);
            if (!windows && !part.toFile().setExecutable(true)) throw new IOException("cannot make " + part + " executable");
            Files.move(part, to, StandardCopyOption.REPLACE_EXISTING);
        }
        try (DirectoryStream<Path> old = Files.newDirectoryStream(dir, "agent-*")) {
            for (Path p : old) if (!p.equals(to)) p.toFile().delete(); // from an earlier release; one still running stays
        }
        return to;
    }

    static String config(Path database, Path dir, String url) throws IOException {
        Properties agreed = new Properties();
        try (InputStream in = WarehouseSync.class.getResourceAsStream("/warehouse-tables.properties")) {
            if (in == null) throw new IOException("warehouse-tables.properties is missing from the JAR");
            agreed.load(new InputStreamReader(in, StandardCharsets.UTF_8));
        }
        if (agreed.isEmpty()) throw new IOException("warehouse-tables.properties lists no tables");
        StringBuilder tables = new StringBuilder();
        StringBuilder columns = new StringBuilder();
        for (String t : new TreeSet<>(agreed.stringPropertyNames())) {
            tables.append(quote(t)).append(',');
            columns.append(quote(t)).append(" = [");
            for (String c : agreed.getProperty(t).split(",")) columns.append(quote(c.trim())).append(',');
            columns.append("]\n");
        }
        return "# Written at each start. Change warehouse-tables.properties in the application instead.\n[derby]\npath = " + quote(database.toString())
            + "\nstate_dir = " + quote(dir.toString()) + "\ntables = [" + tables + "]\ncache_mb = 16\nmax_transaction_memory_mb = 32\nmax_journal_mb = 1024\nmin_free_mb = " + Integer.getInteger("warehouse.min_free_mb", 1024) + "\n\n[[sink]]\ntype = \"gateway\"\nurl = "
            + quote(url) + "\ntoken = \"${DERBYCDC_TOKEN}\"\n" + option("ca_file", System.getProperty("warehouse.ca_file")) + "\n[sink.columns]\n" + columns;
    }

    private static String option(String name, String value) {
        return value == null ? "" : name + " = " + quote(value) + "\n";
    }

    private static String quote(String s) {
        return '"' + s.replace("\\", "\\\\").replace("\"", "\\\"") + '"';
    }
}
