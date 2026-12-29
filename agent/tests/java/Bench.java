import java.sql.*; import java.math.*; import java.util.*; import java.util.concurrent.*; import java.util.concurrent.atomic.*;
/** Bench <dbDir> load <rows> | update <txns> <rows per txn> <threads> <first id, or 0 for ids spread over a million> | latency <count>: prints one line per result. */
public final class Bench {
  static Connection con(String db) throws SQLException { Connection c=DriverManager.getConnection("jdbc:derby:"+db+";create=true"); c.setAutoCommit(false); return c; }
  public static void main(String[] a) throws Exception { String db=a[0];
    switch(a[1]){
      case "load": { int n=Integer.parseInt(a[2]); Connection c=con(db); c.createStatement().execute("create table orders(id int primary key, customer varchar(40) not null, status char(8), amount decimal(12,2), created timestamp, qty smallint, weight double, note varchar(200))");
        PreparedStatement p=c.prepareStatement("insert into orders values(?,?,?,?,?,?,?,?)"); Random g=new Random(1); long t0=1700000000000L;
        for(int i=1;i<=n;i++){ p.setInt(1,i); p.setString(2,"customer "+g.nextInt(100000)); p.setString(3,"new"); p.setBigDecimal(4,BigDecimal.valueOf(g.nextInt(10000000),2)); p.setTimestamp(5,new Timestamp(t0+i*1000L)); p.setInt(6,g.nextInt(100)); p.setDouble(7,g.nextDouble()); p.setString(8,"note "+Long.toString(g.nextLong(),36)+" "+Long.toString(g.nextLong(),36)+" "+Long.toString(g.nextLong(),36)); p.addBatch(); if(i%5000==0){ p.executeBatch(); c.commit(); } }
        p.executeBatch(); c.commit(); break; }
      case "update": { int txns=Integer.parseInt(a[2]), per=Integer.parseInt(a[3]), th=Integer.parseInt(a[4]), first=Integer.parseInt(a[5]); AtomicInteger next=new AtomicInteger(); ExecutorService e=Executors.newFixedThreadPool(th); con(db).commit(); long t=System.nanoTime(); List<Future<?>> f=new ArrayList<>();
        for(int k=0;k<th;k++) f.add(e.submit(()->{ Connection c=con(db); PreparedStatement p=c.prepareStatement("update orders set status=?, amount=amount+1, qty=? where id=?"); int i; while((i=next.getAndIncrement())<txns){ for(int r=0;r<per;r++){ p.setString(1,"s"+i%97); p.setInt(2,i%30000); p.setInt(3,first>0?first+i*per+r:(int)((i*(long)per+r)*611953L%1000000)+1); p.executeUpdate(); } c.commit(); } return null; }));
        for(Future<?> x:f) x.get(); System.out.printf(Locale.ROOT,"%.0f%n",txns/((System.nanoTime()-t)/1e9)); e.shutdown(); break; }
      case "latency": { Connection c=con(db); try{ c.createStatement().execute("create table ticks(id int primary key, ms bigint)"); c.commit(); }catch(SQLException e){ c.rollback(); } Thread.sleep(1500); PreparedStatement p=c.prepareStatement("insert into ticks values(?,?)"); int n=Integer.parseInt(a[2]);
        for(int i=0;i<n;i++){ p.setInt(1,i); p.setLong(2,System.currentTimeMillis()); p.executeUpdate(); c.commit(); Thread.sleep(10+i%7); } break; }
    }
    try{ DriverManager.getConnection("jdbc:derby:;shutdown=true"); }catch(SQLException e){} }
}
