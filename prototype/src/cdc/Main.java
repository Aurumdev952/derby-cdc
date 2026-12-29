package cdc;
import java.io.*; import java.nio.file.*; import java.sql.*; import java.util.*; import java.util.stream.*; import cdc.DerbyLog.*; import cdc.Heap.*; import cdc.Types.Col;

/** Main <derbyDbDir> <derby jdbc url that can run the backup> <pg jdbc url> <workDir> <SCHEMA.TABLE,...> [events.jsonl] */
public final class Main {
  static final class Table { String name,tableId; long container; List<Col> cols=new ArrayList<>(); List<Integer> pk=new ArrayList<>(); boolean catalog; String upsert,delete;
    String target(){ return "\""+name.substring(name.indexOf('.')+1).toLowerCase()+"\""; } }
  static final String SABOTAGE=System.getProperty("sabotage","");   // negative controls: disable one mechanism, expect failure
  final Map<Long,Table> byContainer=new HashMap<>(); final Set<String> trackedIds=new HashSet<>(); final Heap heap=new Heap(); Connection pg; PrintWriter events;
  final Map<Long,LinkedHashMap<Long,Rec>> pending=new HashMap<>(); long applied,txns,changes; 

  public static void main(String[] a) throws Exception { new Main().run(Path.of(a[0]),a[1],a[2],Path.of(a[3]),List.of(a[4].split(",")),a.length>5?a[5]:null); }

  void run(Path db,String derbyUrl,String pgUrl,Path work,List<String> names,String ev) throws Exception {
    System.setProperty("derby.stream.error.file",work.resolve("derby.log").toString()); Files.createDirectories(work);
    if(ev!=null) events=new PrintWriter(new FileWriter(ev,true));
    pg=DriverManager.getConnection(pgUrl); pg.setAutoCommit(false);
    try(Statement s=pg.createStatement()){ s.execute("create schema if not exists derbycdc"); s.execute("create table if not exists derbycdc.state(restart_lsn bigint, applied_lsn bigint)");
      s.execute("create table if not exists derbycdc.heap(c bigint,p bigint,r int,data bytea,primary key(c,p,r))"); s.execute("create table if not exists derbycdc.ovf(c bigint,p bigint,primary key(c,p))"); } pg.commit();
    long restart; Path copy=work.resolve("snapshot").resolve(db.getFileName());
    try(Statement s=pg.createStatement(); ResultSet r=s.executeQuery("select restart_lsn,applied_lsn from derbycdc.state")){ restart=r.next()?r.getLong(1):-1; if(restart>=0) applied=r.getLong(2); }
    if(restart<0) restart=snapshot(derbyUrl,work,copy,names); else { schema(copy,names); resume(); }
    log("streaming from "+DerbyLog.str(restart)+", skipping commits <= "+DerbyLog.str(applied)+", shadow records "+heap.rows.size());
    stream(db.resolve("log"),restart);
  }
  static void log(String s){ System.out.println(java.time.LocalTime.now().withNano(0)+" "+s); System.out.flush(); }

  long snapshot(String derbyUrl,Path work,Path copy,List<String> names) throws Exception {
    Path sd=work.resolve("snapshot"); if(Files.exists(sd)) try(Stream<Path> w=Files.walk(sd)){ for(Path p:w.sorted(Comparator.reverseOrder()).toList()) Files.delete(p); } Files.createDirectories(sd);
    long t=System.nanoTime();
    try(Connection c=DriverManager.getConnection(derbyUrl); CallableStatement s=c.prepareCall("CALL SYSCS_UTIL.SYSCS_BACKUP_DATABASE_AND_ENABLE_LOG_ARCHIVE_MODE(?,0)")){ s.setString(1,sd.toAbsolutePath().toString()); s.execute(); }
    long first; try(Stream<Path> l=Files.list(copy.resolve("log"))){ first=l.map(p->p.getFileName().toString()).filter(n->n.matches("log\\d+\\.dat")).mapToLong(n->Long.parseLong(n.substring(3,n.length()-4))).min().getAsLong(); }
    long restart=first<<32|24; try(DerbyLog l=new DerbyLog(copy.resolve("log"),restart)){ while(l.next()!=null); applied=l.lsn(); }  // end of the backup's log = snapshot LSN
    schema(copy,names);                                          // booting the copy runs recovery: committed state as of the snapshot LSN
    for(long c:byContainer.keySet()) heap.loadContainer(copy.resolve("seg0"),c);
    int n=0; try(Statement s=pg.createStatement()){ s.execute("delete from derbycdc.heap"); s.execute("delete from derbycdc.ovf");
      for(Table tb:byContainer.values()) if(!tb.catalog){ s.execute("drop table if exists "+tb.target());
        s.execute("create table "+tb.target()+"("+tb.cols.stream().map(c->"\""+c.name().toLowerCase()+"\" "+c.pg()).collect(Collectors.joining(","))+",primary key("+tb.pk.stream().map(i->"\""+tb.cols.get(i).name().toLowerCase()+"\"").collect(Collectors.joining(","))+"))"); } }
    for(Rid r:List.copyOf(heap.rows.keySet())){ Table tb=byContainer.get(r.c()); if(tb.catalog||heap.parent.containsKey(r)||heap.ovfPages.contains(new Page(r.c(),r.p()))) continue; Object[] v=image(tb,r); if(v!=null){ upsert(tb,v); n++; } }
    heap.dirtyPages.addAll(heap.ovfPages); save(restart); 
    log("snapshot: "+n+" rows at "+DerbyLog.str(applied)+" in "+(System.nanoTime()-t)/1000000+" ms"); return SABOTAGE.equals("inflight")?applied:restart; }

  void schema(Path copy,List<String> names) throws Exception {
    String u="jdbc:derby:"+copy.toAbsolutePath();
    try(Connection c=DriverManager.getConnection(u)){
      List<String> all=new ArrayList<>(names); all.add("SYS.SYSCONGLOMERATES"); all.add("SYS.SYSCOLUMNS");
      for(String n:all){ Table t=new Table(); t.name=n; t.catalog=n.startsWith("SYS."); String[] p=n.split("\\.");
        try(PreparedStatement s=c.prepareStatement("select t.tableid,g.conglomeratenumber from sys.systables t join sys.sysschemas s on s.schemaid=t.schemaid join sys.sysconglomerates g on g.tableid=t.tableid and not g.isindex where s.schemaname=? and t.tablename=?")){
          s.setString(1,p[0]); s.setString(2,p[1]); ResultSet r=s.executeQuery(); if(!r.next()) throw new IllegalArgumentException("no table "+n); t.tableId=r.getString(1); t.container=r.getLong(2); }
        DatabaseMetaData m=c.getMetaData(); try(ResultSet r=m.getColumns(null,p[0],p[1],null)){ while(r.next()) t.cols.add(new Col(r.getString("COLUMN_NAME"),r.getString("TYPE_NAME"),r.getInt("COLUMN_SIZE"),r.getInt("DECIMAL_DIGITS"))); }
        if(!t.catalog){ TreeMap<Integer,String> k=new TreeMap<>(); try(ResultSet r=m.getPrimaryKeys(null,p[0],p[1])){ while(r.next()) k.put(r.getInt("KEY_SEQ"),r.getString("COLUMN_NAME")); }
          for(String x:k.values()) for(int i=0;i<t.cols.size();i++) if(t.cols.get(i).name().equals(x)) t.pk.add(i);
          if(t.pk.isEmpty()) throw new IllegalArgumentException(n+" has no primary key"); t.cols.forEach(Col::pg); trackedIds.add(t.tableId); sql(t); }
        byContainer.put(t.container,t); } }
    try{ DriverManager.getConnection(u+";shutdown=true"); }catch(SQLException e){ if(!"08006".equals(e.getSQLState())) throw e; } }
  static void sql(Table t){ List<String> q=t.cols.stream().map(c->"\""+c.name().toLowerCase()+"\"").toList(); String pk=t.pk.stream().map(q::get).collect(Collectors.joining(","));
    String set=IntStream.range(0,q.size()).filter(i->!t.pk.contains(i)).mapToObj(i->q.get(i)+"=excluded."+q.get(i)).collect(Collectors.joining(","));
    t.upsert="insert into "+t.target()+" values("+q.stream().map(x->"?").collect(Collectors.joining(","))+") on conflict("+pk+") do "+(set.isEmpty()?"nothing":"update set "+set);
    t.delete="delete from "+t.target()+" where "+t.pk.stream().map(i->q.get(i)+"=?").collect(Collectors.joining(" and ")); }
  void resume() throws Exception { try(Statement s=pg.createStatement()){ s.setFetchSize(5000);
      try(ResultSet r=s.executeQuery("select c,p,r,data from derbycdc.heap")){ while(r.next()) heap.put(new Rid(r.getLong(1),r.getLong(2),r.getInt(3)),Row.read(new In(r.getBytes(4)))); }
      try(ResultSet r=s.executeQuery("select c,p from derbycdc.ovf")){ while(r.next()) heap.ovfPages.add(new Page(r.getLong(1),r.getLong(2))); } } pg.commit(); heap.dirty.clear(); }

  void stream(Path logDir,long restart) throws Exception {
    try(DerbyLog l=new DerbyLog(logDir,restart)){ long lastRep=0; int batch=0;
      for(;;){ Rec r=l.next();
        if(r==null||batch>=5000){ if(batch>0){ save(pending.values().stream().filter(m->!m.isEmpty()).mapToLong(m->m.keySet().iterator().next()).min().orElse(l.lsn())); batch=0; }
          if(System.currentTimeMillis()-lastRep>500){ lastRep=System.currentTimeMillis(); log("at "+DerbyLog.str(l.lsn())+" txns="+txns+" changes="+changes+" pending="+pending.size()); }
          if(r==null){ Thread.sleep(20); continue; } }
        if(r.clr()){ if(SABOTAGE.equals("undo")) continue; var m=pending.get(r.xid); if(m!=null) m.remove(r.undoLsn); continue; }
        if(r.op==DerbyLog.END){ var m=pending.remove(r.xid); if(m!=null&&!m.isEmpty()&&r.commit()&&r.lsn>=applied){ batch+=commit(r,m.values()); applied=r.lsn+1; } continue; }
        if(!byContainer.containsKey(r.container)) continue;
        if(r.op==DerbyLog.INIT_PAGE){ if(SABOTAGE.equals("overflow")) continue; heap.initPage(r); batch++; continue; }                 // page formatting commits in its own nested transaction
        pending.computeIfAbsent(r.xid,k->new LinkedHashMap<>()).put(r.lsn,r); } } }

  /** Apply one source transaction: net row changes, deletes before upserts so key moves and swaps are safe. */
  int commit(Rec end,Collection<Rec> ops) throws SQLException {
    Map<Rid,Object[]> before=new LinkedHashMap<>(); Set<Rid> touched=new LinkedHashSet<>();
    for(Rec r:ops) for(Rid t:heap.targets(r)){ touched.add(t); Rid h=heap.head(t); if(h!=null&&!before.containsKey(h)) before.put(h,image(byContainer.get(h.c()),h)); }
    for(Rec r:ops) heap.apply(r);
    for(Rid t:touched){ Rid h=heap.head(t); if(h!=null) before.putIfAbsent(h,null); }
    List<Object[]> ups=new ArrayList<>(); List<Table> upT=new ArrayList<>(); int n=0;
    for(var e:before.entrySet()){ Table t=byContainer.get(e.getKey().c()); Object[] b=e.getValue(), a=image(t,e.getKey()); if(a==null&&b==null||Arrays.deepEquals(a,b)) continue;
      if(t.catalog){ Object[] w=a!=null?a:b; if(t.name.endsWith("CONGLOMERATES")&&((byte[])w[4])[0]!=0) continue;   // index-only change
        Object id=a!=null?a[t.name.endsWith("COLUMNS")?0:1]:b[t.name.endsWith("COLUMNS")?0:1]; if(trackedIds.contains(id)) throw new IllegalStateException("DDL on tracked table "+id+" via "+t.name+" at "+DerbyLog.str(end.lsn)+": re-snapshot required"); continue; }
      if(b!=null&&(a==null||t.pk.stream().anyMatch(i->!Objects.deepEquals(a[i],b[i])))){ PreparedStatement d=ps(t.delete); int k=1; for(int i:t.pk) d.setObject(k++,b[i]); d.addBatch(); }
      if(a!=null){ ups.add(a); upT.add(t); } n++; emit(t,end,b,a); }
    if(n>0){ flush(); for(int i=0;i<ups.size();i++) upsert(upT.get(i),ups.get(i)); flush(); txns++; changes+=n; }
    return Math.max(n,1); }
  Object[] image(Table t,Rid h){ byte[][] raw=heap.read(h,t.cols.size()); if(raw==null) return null; Object[] v=new Object[raw.length]; for(int i=0;i<v.length;i++) v[i]=t.catalog&&i>1?(Object)raw[i]:Types.decode(t.cols.get(i),raw[i]); return v; }
  void upsert(Table t,Object[] v) throws SQLException { PreparedStatement p=ps(t.upsert); for(int i=0;i<v.length;i++) if(v[i]==null) p.setNull(i+1,java.sql.Types.NULL); else p.setObject(i+1,v[i]); p.addBatch(); }

  final Map<String,PreparedStatement> stmts=new LinkedHashMap<>();
  PreparedStatement ps(String q) throws SQLException { PreparedStatement p=stmts.get(q); if(p==null) stmts.put(q,p=pg.prepareStatement(q)); return p; }
  void flush() throws SQLException { for(PreparedStatement p:stmts.values()) p.executeBatch(); }
  /** Rows, shadow and position commit together, so a crash at any point resumes exactly once. */
  void save(long restart) throws SQLException {
    PreparedStatement u=ps("insert into derbycdc.heap values(?,?,?,?) on conflict(c,p,r) do update set data=excluded.data"), d=ps("delete from derbycdc.heap where c=? and p=? and r=?");
    for(Rid r:heap.dirty){ Row x=heap.rows.get(r); PreparedStatement p=x==null?d:u; p.setLong(1,r.c()); p.setLong(2,r.p()); p.setInt(3,r.r()); if(x!=null)p.setBytes(4,x.bytes()); p.addBatch(); }
    PreparedStatement oa=ps("insert into derbycdc.ovf values(?,?) on conflict do nothing"), od=ps("delete from derbycdc.ovf where c=? and p=?");
    for(Page g:heap.dirtyPages){ PreparedStatement p=heap.ovfPages.contains(g)?oa:od; p.setLong(1,g.c()); p.setLong(2,g.p()); p.addBatch(); }
    flush(); try(Statement s=pg.createStatement()){ s.execute("delete from derbycdc.state"); s.execute("insert into derbycdc.state values("+restart+","+applied+")"); }
    if(events!=null) events.flush(); pg.commit(); heap.dirty.clear(); heap.dirtyPages.clear(); }
  void emit(Table t,Rec end,Object[] b,Object[] a){ if(events==null) return; events.println("{\"op\":\""+(b==null?"c":a==null?"d":"u")+"\",\"source\":{\"table\":\""+t.name+"\",\"lsn\":\""+DerbyLog.str(end.lsn)+"\",\"txId\":"+end.xid+"},\"before\":"+json(t,b)+",\"after\":"+json(t,a)+"}"); }
  static String json(Table t,Object[] v){ if(v==null) return "null"; StringBuilder s=new StringBuilder("{"); for(int i=0;i<v.length;i++){ Object x=v[i]; s.append(i>0?",":"").append('"').append(t.cols.get(i).name()).append("\":");
      if(x==null||x instanceof Number||x instanceof Boolean) s.append(x); else { String z=x instanceof byte[] q?"<"+q.length+" bytes>":x.toString(); if(z.length()>80) z=z.substring(0,80)+"...("+z.length()+")"; s.append('"').append(z.replace("\\","\\\\").replace("\"","\\\"").replaceAll("\\p{Cntrl}"," ")).append('"'); } } return s.append('}').toString(); }
}
