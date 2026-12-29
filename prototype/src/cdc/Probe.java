package cdc;
import java.nio.file.*; import java.sql.*; import java.util.*;
/** Probe <scenario> <dir> <port> <pgUrl>: one operational hazard against a live CDC subprocess. */
public final class Probe {
  static Connection c; static Path dir; static String net,pg,sc; static Process cdc; static ProcessHandle live; static boolean alive(){ return live!=null?live.isAlive():cdc.isAlive(); } static Path log;
  static void x(String q) throws SQLException { try(Statement s=c.createStatement()){ s.execute(q); } }
  static void startCdc() throws Exception { cdc=new ProcessBuilder("java","-Xmx512m","-Dsabotage="+System.getProperty("sabotage",""),"-cp",System.getProperty("java.class.path"),"cdc.Main",dir.resolve("db").toString(),net,pg,dir.resolve("work").toString(),"APP.T,APP.E").redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start(); Runtime.getRuntime().addShutdownHook(new Thread(cdc::destroyForcibly)); }
  static String count(String q) { try(Connection p=DriverManager.getConnection(pg); ResultSet r=p.createStatement().executeQuery(q)){ r.next(); return r.getString(1); }catch(SQLException e){ return "?"; } }
  static void sync(String mark) throws Exception { x("insert into e values("+mark+",'mark')"); if(!c.getAutoCommit()) c.commit(); for(int i=0;i<150;i++){ if("1".equals(count("select count(*) from e where id="+mark))||!alive()) return; Thread.sleep(100); } }
  static void fill(int from,int n) throws SQLException { c.setAutoCommit(false); try(PreparedStatement p=c.prepareStatement("insert into t values(?,?,?)")){ for(int i=from;i<from+n;i++){ p.setInt(1,i); p.setInt(2,i); p.setString(3,"v".repeat(i%400)); p.addBatch(); if(i%2000==0) p.executeBatch(); } p.executeBatch(); } c.commit(); c.setAutoCommit(true); }
  static long minLog() throws Exception { try(var l=Files.list(dir.resolve("db/log"))){ return l.map(p->p.getFileName().toString()).filter(n->n.matches("log\\d+\\.dat")).mapToLong(n->Long.parseLong(n.substring(3,n.length()-4))).min().getAsLong(); } }
  static long logs() throws Exception { try(var l=Files.list(dir.resolve("db/log"))){ return l.filter(p->p.toString().endsWith(".dat")).count(); } }
  static void reopen() throws Exception { c.close(); try{ DriverManager.getConnection("jdbc:derby:"+dir.resolve("db")+";shutdown=true"); }catch(SQLException e){} c=DriverManager.getConnection("jdbc:derby:"+dir.resolve("db")); }
  public static void main(String[] a) throws Exception { sc=a[0]; dir=Path.of(a[1]).toAbsolutePath(); pg=a[3]; net="jdbc:derby://127.0.0.1:"+a[2]+"/"+dir.resolve("db"); log=dir.resolve("cdc.log"); Files.createDirectories(dir); boolean phase2=sc.equals("crash2");
    new org.apache.derby.drda.NetworkServerControl(java.net.InetAddress.getByName("127.0.0.1"),Integer.parseInt(a[2])).start(null);
    c=DriverManager.getConnection("jdbc:derby:"+dir.resolve("db")+(phase2?"":";create=true")); 
    if(!phase2){ x("create table t(id int primary key, a int, s varchar(500))"); x("create table e(id int primary key, s varchar(100))"); x("create table src(id int primary key, s varchar(100))"); if(!sc.equals("bulk")) x("insert into e values(-1,'x')"); fill(0,5000); x("delete from t where mod(id,2)=0"); }
    Connection open=null; if(sc.startsWith("inflight")){ open=DriverManager.getConnection("jdbc:derby:"+dir.resolve("db")); open.setAutoCommit(false); Statement o=open.createStatement(); o.execute("update t set a=-7 where id<100"); o.execute("insert into t values(2,2,'inflight')"); o.execute("delete from t where id=4999"); if(sc.equals("inflightlong")) o.execute("insert into t select id+700000,a,s from t where id>4000"); }
    if(phase2&&sc.equals("crash2")&&System.getProperty("live")!=null){ long pid=Long.parseLong(Files.readString(dir.resolve("pid"))); live=ProcessHandle.of(pid).orElseThrow(); } else startCdc();
    for(int i=0;i<150&&"?".equals(count("select count(*) from t"));i++) Thread.sleep(100); if(!sc.equals("bulk")) sync(phase2?"1001":"1000"); if(open!=null){ open.commit(); open.close(); }
    switch(sc){
      case "inplace" -> { x("call syscs_util.syscs_inplace_compress_table('APP','T',1,1,1)"); x("update t set a=a+1 where id<3000"); x("delete from t where id<500"); }
      case "compress" -> { x("call syscs_util.syscs_compress_table('APP','T',0)"); x("update t set a=a+1"); }
      case "truncate" -> { x("truncate table t"); x("insert into t values(1,1,'after')"); }
      case "addcolumn" -> { x("alter table t add column extra int default 7"); x("update t set a=a+1"); }
      case "createindex" -> { x("create index t_a on t(a)"); x("update t set a=a+1 where id<3000"); }
      case "bulk" -> { for(int i=0;i<500;i++) x("insert into src values("+i+",'b')"); x("insert into e select * from src"); x("update e set s='c' where id<100"); }
      case "import" -> { Path f=dir.resolve("i.csv"); StringBuilder b=new StringBuilder(); for(int i=100000;i<103000;i++) b.append(i+","+i+",\"imp\"\n"); Files.writeString(f,b); x("call syscs_util.syscs_import_table('APP','T','"+f+"',null,null,null,0)"); }
      case "crash1" -> { c.setAutoCommit(false); x("update t set a=-1 where id<2000"); fillOpen(); Connection d=DriverManager.getConnection("jdbc:derby:"+dir.resolve("db")); d.createStatement().execute("update e set s='durable' where id=-1"); /* commit forces the open txn's records to disk */ Files.writeString(dir.resolve("pid"),""+cdc.pid()); Runtime.getRuntime().halt(9); }
      case "inflight","inflightlong" -> x("update t set a=a+1 where id<50");
      case "crash2" -> { x("update t set a=a+1 where id<2000"); }
      case "prune" -> { fill(200000,30000); sync("2000"); x("call syscs_util.syscs_checkpoint_database()"); long before=logs(), keep=Long.parseLong(count("select restart_lsn from derbycdc.state"))>>>32, ck=keep; int del=0; Thread.sleep(1200); for(long n=minLog();n<ck-1;n++) if(Files.deleteIfExists(dir.resolve("db/log/log"+n+".dat"))) del++;
          System.out.println("  log files "+before+", deleted "+del+" already consumed"); cdc.destroyForcibly().waitFor(); fill(300000,2000); reopen(); x("delete from t where id<100"); startCdc(); }
      case "lostlog" -> { cdc.destroyForcibly().waitFor(); x("call syscs_util.syscs_disable_log_archive_mode(1)"); fill(200000,30000); for(int i=0;i<2;i++){ x("call syscs_util.syscs_checkpoint_database()"); fill(300000+i*20000,20000); } startCdc(); }
      case "lag" -> { List<Double> ms=new ArrayList<>(); try(Connection p=DriverManager.getConnection(pg); PreparedStatement q=p.prepareStatement("select 1 from e where id=?")){ for(int i=0;i<200;i++){ x("insert into e values("+(5000+i)+",'l')"); long t=System.nanoTime(); q.setInt(1,5000+i); while(true){ try(ResultSet r=q.executeQuery()){ if(r.next()) break; } } ms.add((System.nanoTime()-t)/1e6); } } Collections.sort(ms); System.out.printf("  commit->visible in Postgres, n=200: p50 %.1f ms, p95 %.1f ms, max %.1f ms%n",ms.get(100),ms.get(190),ms.get(199));
          for(int k=0;k<3;k++){ cdc.destroyForcibly().waitFor(); fill(1000000*(k+1),100000); x("insert into e values("+(8000+k)+",'end')"); startCdc(); while("?".equals(count("select 1 from e where id=-1"))) Thread.sleep(5); long t=System.nanoTime(), z=0; while(!"1".equals(count("select count(*) from e where id="+(8000+k)))) Thread.sleep(20); System.out.printf("  backlog of 100000 inserts drained in %.2f s including JVM start and shadow reload%n",(System.nanoTime()-t)/1e9); } }
      case "lostlive" -> { new ProcessBuilder("kill","-STOP",""+cdc.pid()).start().waitFor(); x("call syscs_util.syscs_disable_log_archive_mode(1)"); fill(200000,30000); for(int i=0;i<2;i++){ x("call syscs_util.syscs_checkpoint_database()"); fill(300000+i*20000,20000); } new ProcessBuilder("kill","-CONT",""+cdc.pid()).start().waitFor(); }
      default -> throw new IllegalArgumentException(sc); }
    sync("9999"); Thread.sleep(300);
    String last=Files.readAllLines(log).stream().filter(l->l.contains("Exception in thread")).reduce((p,q)->q).orElse(null);
    System.out.println(alive()?"  cdc alive":"  cdc HALTED: "+last); if(alive()) Verify.main(new String[]{net,pg,"APP.T,APP.E"}); if(live!=null) live.destroyForcibly(); System.exit(3); }
  static void fillOpen() throws SQLException { try(PreparedStatement p=c.prepareStatement("insert into t values(?,0,'never committed')")){ for(int i=0;i<3000;i++){ p.setInt(1,900000+i); p.executeUpdate(); } } }
}
