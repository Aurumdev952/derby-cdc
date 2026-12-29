package cdc;
import java.io.*; import java.math.*; import java.sql.*; import java.util.*; import java.util.concurrent.atomic.*;
/** App <dbDir> <port> <seconds> <threads>: the "production" process that owns the embedded Derby database. */
public final class App {
  static final AtomicLong ok=new AtomicLong(), rb=new AtomicLong(), sp=new AtomicLong(), err=new AtomicLong(); static final Map<String,Integer> errs=new TreeMap<>();
  static String url; static volatile long stop;
  public static void main(String[] a) throws Exception {
    url="jdbc:derby:"+a[0]; int secs=Integer.parseInt(a[2]), n=Integer.parseInt(a[3]);
    new org.apache.derby.drda.NetworkServerControl(java.net.InetAddress.getByName("127.0.0.1"),Integer.parseInt(a[1])).start(null);
    try(Connection c=DriverManager.getConnection(url+";create=true"); Statement s=c.createStatement()){
      s.execute("create table accounts(id int primary key, balance bigint not null)");
      s.execute("create table docs(id bigint generated always as identity primary key, vc varchar(3000), w1 varchar(3000), w2 varchar(3000), ch char(10), n numeric(18,4), d date, t time, ts timestamp, db double, r real, sm smallint, b boolean, vb varchar(50) for bit data, body clob(2M), bin blob(2M))");
      s.execute("create table kv(k1 int not null, k2 varchar(20) not null, v varchar(200), primary key(k1,k2))"); s.execute("create index kv_v on kv(v)");
      for(int i=0;i<200;i++) s.execute("insert into accounts values("+i+",1000)"); for(int i=0;i<500;i++) s.execute("insert into kv values("+i+",'s"+i%7+"','init')"); }
    try(Connection c=DriverManager.getConnection(url)){ c.setAutoCommit(false); Random g=new Random(1); for(int i=0;i<300;i++) insertDoc(c,g); c.commit(); for(String t:new String[]{"ACCOUNTS","DOCS","KV"}) c.createStatement().execute("call syscs_util.syscs_update_statistics('APP','"+t+"',null)"); c.commit(); }
    System.out.println("READY"); stop=System.currentTimeMillis()+secs*1000L; List<Thread> ts=new ArrayList<>();
    for(int i=0;i<n;i++){ int seed=i+100*Integer.getInteger("seed",0); Thread t=new Thread(()->work(seed)); t.start(); ts.add(t); }
    Thread ddl=new Thread(()->{ int i=0; while(System.currentTimeMillis()<stop) try(Connection c=DriverManager.getConnection(url); Statement s=c.createStatement()){ s.execute("create table junk"+i+"(x int)"); s.execute("insert into junk"+i+" values 1"); s.execute("drop table junk"+i++); s.execute("call syscs_util.syscs_checkpoint_database()"); Thread.sleep(1500); }catch(Exception e){} }); ddl.start(); ts.add(ddl);
    for(Thread t:ts) t.join(); System.out.println("DONE committed="+ok+" rolledback="+rb+" savepointRollbacks="+sp+" errors="+err+" "+errs);
    System.in.read(); try{ DriverManager.getConnection("jdbc:derby:;shutdown=true"); }catch(SQLException e){} System.exit(0); }

  static String str(Random g,int max){ int n=g.nextInt(max+1); StringBuilder b=new StringBuilder(n); for(int i=0;i<n;i++) b.append(g.nextInt(12)==0?"é漢ß".charAt(g.nextInt(3)):(char)('a'+g.nextInt(26))); return b.toString(); }
  static String big(Random g){ return g.nextInt(4)==0?null:str(g,g.nextInt(5)==0?150000:g.nextInt(3)==0?20000:200); }
  static byte[] bin(Random g){ if(g.nextInt(3)==0) return null; byte[] b=new byte[g.nextInt(5)==0?g.nextInt(120000):g.nextInt(60)]; g.nextBytes(b); return b; }
  static void insertDoc(Connection c,Random g) throws SQLException { try(PreparedStatement p=c.prepareStatement("insert into docs(vc,w1,w2,ch,n,d,t,ts,db,r,sm,b,vb,body,bin) values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")){
      p.setString(1,g.nextInt(5)==0?null:str(g,60)); p.setString(2,str(g,40)); p.setString(3,g.nextBoolean()?null:str(g,2500)); p.setString(4,str(g,10)); p.setBigDecimal(5,g.nextInt(5)==0?null:new BigDecimal(BigInteger.valueOf(g.nextLong()%1000000000000L),4));
      p.setDate(6,new java.sql.Date(g.nextInt()*1000L)); p.setTime(7,new Time(g.nextInt()*1000L)); Timestamp ts=new Timestamp(g.nextInt()*1000L); ts.setNanos(g.nextInt(1000000)*1000); p.setTimestamp(8,ts); p.setDouble(9,g.nextGaussian()); p.setFloat(10,g.nextFloat()); p.setShort(11,(short)g.nextInt()); p.setBoolean(12,g.nextBoolean());
      byte[] vb=new byte[g.nextInt(50)]; g.nextBytes(vb); p.setBytes(13,vb); String b=big(g); if(b!=null&&g.nextBoolean()) p.setCharacterStream(14,new StringReader(b)); else p.setString(14,b); byte[] x=bin(g); if(x!=null&&g.nextBoolean()) p.setBinaryStream(15,new ByteArrayInputStream(x)); else p.setBytes(15,x); p.executeUpdate(); } }
  static void exec(Connection c,String q,Object... v) throws SQLException { try(PreparedStatement p=c.prepareStatement(q)){ for(int i=0;i<v.length;i++) if(v[i] instanceof byte[] b) p.setBytes(i+1,b); else if(v[i]==null) p.setNull(i+1,java.sql.Types.VARCHAR); else p.setObject(i+1,v[i]); p.executeUpdate(); } }
  static void op(Connection c,Random g) throws SQLException {
    switch(g.nextInt(10)){
      case 0,1,2 -> { int x=g.nextInt(200),y=g.nextInt(200),m=g.nextInt(50); exec(c,"update accounts set balance=balance-"+m+" where id="+Math.min(x,y)); exec(c,"update accounts set balance=balance+"+m+" where id="+Math.max(x,y)); }
      case 3 -> insertDoc(c,g);
      case 4 -> exec(c,"update docs set vc=?, w1=? where id=?",str(g,2900),str(g,2900),(long)g.nextInt(3000));   // grow in place -> row spills to overflow pages
      case 5 -> { long id=g.nextInt(3000); String b=big(g); try(PreparedStatement p=c.prepareStatement("update docs set body=?, n=n+1 where id=?")){ p.setString(1,b); p.setLong(2,id); p.executeUpdate(); } }
      case 6 -> { long id=g.nextInt(3000); exec(c,"delete from docs where id=?",id); }
      case 7 -> exec(c,"insert into kv values(?,?,?)",g.nextInt(1500),"s"+g.nextInt(7),str(g,60));              // often a duplicate key: statement-level rollback
      case 8 -> exec(c,"update kv set k1=k1+10000 where k1=?",g.nextInt(1500));                                 // primary-key change
      default -> { int k=g.nextInt(1500); exec(c,"delete from kv where k1 between ? and ?",k,k+3); exec(c,"insert into kv values(?,?,?)",k,"s0","reborn"); } } }  // delete + reinsert same key
  static void work(int seed){ Random g=new Random(seed*7919L+3); try(Connection c=DriverManager.getConnection(url)){ c.setAutoCommit(false); c.createStatement().execute("call syscs_util.syscs_set_database_property('derby.locks.waitTimeout','1')");
      while(System.currentTimeMillis()<stop){ try{ int k=1+g.nextInt(6); for(int i=0;i<k;i++){ if(g.nextInt(6)==0){ Savepoint s=c.setSavepoint(); op(c,g); op(c,g); c.rollback(s); sp.incrementAndGet(); } else try{ op(c,g); }catch(SQLException e){ if(!"23505".equals(e.getSQLState())) throw e; } }
            if(g.nextInt(150)==0) Thread.sleep(700);                                                          // long-running open transaction
            if(g.nextInt(7)==0){ c.rollback(); rb.incrementAndGet(); } else { c.commit(); ok.incrementAndGet(); } }
          catch(SQLException e){ err.incrementAndGet(); synchronized(errs){ errs.merge(e.getSQLState(),1,Integer::sum); } c.rollback(); } } }catch(Exception e){ e.printStackTrace(); } }
}
