package pos;

import derbycdc.WarehouseSync;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Random;
import org.apache.derby.drda.NetworkServerControl;

/**
 * Stands in for the real POS: the main computer starts Derby's network server on a ready-made database, applies
 * migrations, and tills sell through port 1527. The tables are invented. Only the marked line concerns the warehouse.
 */
public final class SamplePos {
    /** Releases of the application, as lists of migrations. */
    static final String[][] MIGRATIONS = {
        {"create table PRODUCT(ID int generated always as identity primary key, NAME varchar(120) not null, BARCODE varchar(40), PRICE decimal(12,2), STOCK int)",
         "create table CUSTOMER(ID int generated always as identity primary key, FULL_NAME varchar(120), PHONE varchar(20), INSURANCE_NO varchar(30))",
         "create table SALE(ID bigint generated always as identity primary key, SOLD_AT timestamp not null, CUSTOMER_ID int references CUSTOMER, CASHIER varchar(60), STATUS varchar(12) not null, TOTAL decimal(12,2))",
         "create table SALE_ITEM(SALE_ID bigint not null references SALE, LINE_NO int not null, PRODUCT_ID int not null references PRODUCT, QUANTITY decimal(10,2) not null, UNIT_PRICE decimal(12,2), primary key(SALE_ID, LINE_NO))"},
        {"alter table SALE_ITEM add column BATCH_NO varchar(30) default 'UNKNOWN'", "alter table SALE_ITEM add column EXPIRY date", "alter table CUSTOMER add column NOTES varchar(200)"},
        {"rename column SALE.STATUS to SALE_STATE"}, // breaks the agreement: the warehouse must notice
    };
    static final Random random = new Random();
    static String url;

    public static void main(String[] a) throws Exception {
        Path database = Path.of(a[0]).toAbsolutePath();
        int port = Integer.parseInt(a[1]);
        int release = Integer.parseInt(a[2]);
        var server = new NetworkServerControl(InetAddress.getByName("127.0.0.1"), port);
        server.start(new PrintWriter(System.err));
        for (int i = 0; ; i++) {
            try { server.ping(); break; } catch (Exception e) { if (i > 100) throw e; Thread.sleep(100); }
        }
        url = "jdbc:derby://127.0.0.1:" + port + "/" + database.toString().replace('\\', '/');
        boolean template = !Files.exists(database);
        try (Connection c = DriverManager.getConnection(url + (template ? ";create=true" : ";create=false;upgrade=true"))) {
            migrate(c, release);
            if (template) seed(c);
        }

        WarehouseSync.start(database, System.getenv("WAREHOUSE_URL"), System.getenv("WAREHOUSE_TOKEN")); // <-- the whole integration

        System.out.println("READY java " + Runtime.version() + ", derby " + org.apache.derby.tools.sysinfo.getVersionString());
        var in = new BufferedReader(new InputStreamReader(System.in));
        for (String l; (l = in.readLine()) != null && !l.equals("quit"); ) {
            try {
                System.out.println("OK " + command(l.split(" ", 2)));
            } catch (Exception e) {
                System.out.println("ERR " + e);
            }
        }
        server.shutdown();
        System.exit(0);
    }

    static Object command(String[] w) throws Exception {
        try (Connection c = DriverManager.getConnection(url)) {
            switch (w[0]) {
                case "sell": return sell(c, Integer.parseInt(w[1]));
                case "sql":
                    try (Statement s = c.createStatement()) { s.execute(w[1]); return s.getUpdateCount(); }
                case "dump": return dump(c, Path.of(w[1]));
                default: throw new IllegalArgumentException(w[0]);
            }
        }
    }

    static void migrate(Connection c, int release) throws SQLException {
        try (Statement s = c.createStatement()) {
            int have = 0;
            try (ResultSet r = s.executeQuery("select max(V) from SCHEMA_VERSION")) { r.next(); have = r.getInt(1); }
            catch (SQLException missing) { s.execute("create table SCHEMA_VERSION(V int)"); }
            for (; have < release; have++) {
                for (String m : MIGRATIONS[have]) s.execute(m);
                s.execute("insert into SCHEMA_VERSION values " + (have + 1));
            }
        }
    }

    static void seed(Connection c) throws SQLException {
        try (Statement s = c.createStatement()) {
            for (int i = 1; i <= 50; i++) {
                s.execute("insert into PRODUCT(NAME,BARCODE,PRICE,STOCK) values('Médicament " + i + " 500mg','60010" + (1000 + i) + "'," + i * 100 + ",1000)");
                s.execute("insert into CUSTOMER(FULL_NAME,PHONE,INSURANCE_NO) values('PRIVATE-NAME-" + i + "','PRIVATE-PHONE-" + i + "','PRIVATE-INS-" + i + "')");
            }
        }
    }

    /** One transaction per sale. Returns the median and 99th percentile time of a sale in microseconds. */
    static String sell(Connection c, int n) throws SQLException {
        c.setAutoCommit(false);
        long[] took = new long[n];
        try (var sale = c.prepareStatement("insert into SALE(SOLD_AT,CUSTOMER_ID,CASHIER,STATUS,TOTAL) values(current_timestamp,?,'till','PAID',?)", Statement.RETURN_GENERATED_KEYS);
             PreparedStatement item = c.prepareStatement("insert into SALE_ITEM(SALE_ID,LINE_NO,PRODUCT_ID,QUANTITY,UNIT_PRICE) values(?,?,?,?,?)");
             PreparedStatement stock = c.prepareStatement("update PRODUCT set STOCK=STOCK-? where ID=?")) {
            for (int i = 0; i < n; i++) {
                long t = System.nanoTime();
                sale.setInt(1, 1 + random.nextInt(50));
                sale.setInt(2, random.nextInt(50000));
                sale.executeUpdate();
                long id;
                try (ResultSet r = sale.getGeneratedKeys()) { r.next(); id = r.getBigDecimal(1).longValue(); }
                for (int line = 1; line <= 1 + random.nextInt(4); line++) {
                    int product = 1 + random.nextInt(50), quantity = 1 + random.nextInt(5);
                    item.setLong(1, id); item.setInt(2, line); item.setInt(3, product); item.setInt(4, quantity); item.setInt(5, product * 100);
                    item.executeUpdate();
                    stock.setInt(1, quantity); stock.setInt(2, product);
                    stock.executeUpdate();
                }
                c.commit();
                took[i] = (System.nanoTime() - t) / 1000;
            }
        }
        java.util.Arrays.sort(took);
        return n == 0 ? "0 0" : took[n / 2] + " " + took[n * 99 / 100];
    }

    /** Every row as Derby itself reports it, tab separated: table, then column=value. */
    static int dump(Connection c, Path to) throws Exception {
        int rows = 0;
        try (PrintWriter o = new PrintWriter(Files.newBufferedWriter(to)); Statement s = c.createStatement()) {
            for (String t : new String[] {"PRODUCT", "CUSTOMER", "SALE", "SALE_ITEM"}) {
                try (ResultSet r = s.executeQuery("select * from " + t)) {
                    for (; r.next(); rows++) {
                        o.print("APP." + t);
                        for (int i = 1; i <= r.getMetaData().getColumnCount(); i++) o.print("\t" + r.getMetaData().getColumnName(i) + "=" + r.getString(i));
                        o.print("\n");
                    }
                }
            }
        }
        return rows;
    }
}
