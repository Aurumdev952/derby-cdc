package cdc;
import java.io.*; import java.nio.*; import java.nio.file.*; import java.util.*; import cdc.DerbyLog.*;

/** Shadow of Derby heap records, keyed by physical record id. Supplies keys and before-images that the log omits. */
final class Heap {
  record Rid(long c,long p,int r){} record Page(long c,long p){}
  static final int DELETED=1, OVERFLOW=2, HAS_FIRST=4;
  static final int F_NULL=1, F_OVERFLOW=2, F_NONEXISTENT=5, F_FIXED=0x20;
  record Field(int st,byte[] d){ boolean isNull(){return (st&F_NULL)!=0;} boolean ovf(){return (st&F_OVERFLOW)!=0&&!isNull();} boolean absent(){return (st&5)==F_NONEXISTENT;} }
  static final class Row { int st,id,first; long ovPage; int ovId; Field[] f={}; 
    static Row read(In in){ Row r=new Row(); r.st=in.u8(); r.id=in.cint();
      if((r.st&OVERFLOW)!=0){ r.ovPage=in.clong(); r.ovId=in.cint(); }
      if((r.st&HAS_FIRST)!=0) r.first=in.cint();
      int n=(r.st&OVERFLOW)==0||(r.st&HAS_FIRST)!=0?in.cint():0; r.f=new Field[n]; for(int i=0;i<n;i++) r.f[i]=field(in); return r; }
    static Field field(In in){ int s=in.u8(); if((s&F_NULL)!=0) return new Field(s,null); int n=(s&F_FIXED)!=0?in.u16():in.cint(); return new Field(s&~F_FIXED,in.take(n)); }
    byte[] bytes(){ ByteArrayOutputStream o=new ByteArrayOutputStream(); o.write(st); ci(o,id); if((st&OVERFLOW)!=0){cl(o,ovPage);ci(o,ovId);} if((st&HAS_FIRST)!=0)ci(o,first);
      if((st&OVERFLOW)==0||(st&HAS_FIRST)!=0){ ci(o,f.length); for(Field x:f){ o.write(x.st); if(!x.isNull()){ci(o,x.d.length);o.writeBytes(x.d);} } } return o.toByteArray(); }
    static void ci(OutputStream o,int v){ try{ o.write(v>>>24|0x80);o.write(v>>>16);o.write(v>>>8);o.write(v);}catch(IOException e){throw new UncheckedIOException(e);} }
    static void cl(OutputStream o,long v){ try{ o.write((int)(v>>>56)|0x80); for(int s=48;s>=0;s-=8)o.write((int)(v>>>s));}catch(IOException e){throw new UncheckedIOException(e);} } }

  final Map<Rid,Row> rows=new HashMap<>(); final Map<Rid,Rid> parent=new HashMap<>(); final Set<Page> ovfPages=new HashSet<>();
  final Set<Rid> dirty=new HashSet<>(); final Set<Page> dirtyPages=new HashSet<>();

  private List<Rid> kids(Rid at,Row r){ List<Rid> k=new ArrayList<>(2); if((r.st&OVERFLOW)!=0) k.add(new Rid(at.c,r.ovPage,r.ovId));
    for(Field f:r.f) if(f.ovf()) k.add(ptr(at.c,f)); return k; }
  private static Rid ptr(long c,Field f){ In in=new In(f.d); return new Rid(c,in.clong(),in.cint()); }
  void put(Rid at,Row r){ Row old=rows.put(at,r); if(old!=null) for(Rid k:kids(at,old)) parent.remove(k,at); if(r!=null) for(Rid k:kids(at,r)) parent.put(k,at); dirty.add(at); }
  void remove(Rid at){ Row old=rows.remove(at); if(old!=null) for(Rid k:kids(at,old)) parent.remove(k,at); dirty.add(at); }
  void initPage(Rec r){ Page p=new Page(r.container,r.page); if((r.initFlag&2)!=0?ovfPages.add(p):ovfPages.remove(p)) dirtyPages.add(p); }

  /** Head record id owning this piece, or null for an orphaned overflow piece. */
  Rid head(Rid at){ for(Rid p;(p=parent.get(at))!=null;) at=p; return ovfPages.contains(new Page(at.c,at.p))?null:at; }
  Set<Rid> targets(Rec r){ Set<Rid> s=new LinkedHashSet<>(); if(r.recIds!=null) for(int i:r.recIds) s.add(new Rid(r.container,r.page,i)); else s.add(new Rid(r.container,r.page,r.recId)); return s; }

  void apply(Rec r){ Rid at=new Rid(r.container,r.page,r.recId); In in=new In(r.data.b,r.data.p);
    switch(r.op){
      case DerbyLog.INSERT -> put(at,Row.read(in));
      case DerbyLog.DELETE -> { Row o=need(at,r); Row n=copy(o); n.st|=DELETED; put(at,n); }
      case DerbyLog.UPDATE -> { Row o=need(at,r), n=Row.read(in); for(int i=0;i<n.f.length;i++) if(n.f[i].absent()&&i<o.f.length) n.f[i]=o.f[i]; put(at,n); }
      case DerbyLog.UPDATE_FIELD -> { Row n=copy(need(at,r)); n.f[r.fieldId-n.first]=Row.field(in); put(at,n); }
      case DerbyLog.PURGE -> { for(Rid t:targets(r)) remove(t); }
      case DerbyLog.COPY_ROWS -> { for(Rid t:targets(r)) put(t,Row.read(in)); }
      default -> throw new IllegalStateException("op "+r.op); } }
  private Row need(Rid at,Rec r){ Row o=rows.get(at); if(o==null&&at.p==1&&at.r==6) throw new IllegalStateException("DDL rewrote the row format of tracked container "+at.c+" at "+DerbyLog.str(r.lsn)+": re-snapshot required"); if(o==null) throw new IllegalStateException("log touches unknown record "+at+" op "+r.op+" at "+DerbyLog.str(r.lsn)); return o; }
  private static Row copy(Row o){ Row n=new Row(); n.st=o.st;n.id=o.id;n.first=o.first;n.ovPage=o.ovPage;n.ovId=o.ovId;n.f=o.f.clone(); return n; }

  /** Reassemble a logical row (following overflow chains); null when absent or deleted. */
  byte[][] read(Rid head,int ncols){ Row r=rows.get(head); if(r==null||(r.st&DELETED)!=0) return null; byte[][] out=new byte[ncols][]; Rid at=head;
    for(;;){ for(int i=0;i<r.f.length;i++){ int c=r.first+i; if(c<ncols&&!r.f[i].isNull()) out[c]=r.f[i].ovf()?longCol(ptr(at.c,r.f[i])):r.f[i].d; }
      if((r.st&OVERFLOW)==0) return out; at=new Rid(at.c,r.ovPage,r.ovId); r=rows.get(at); if(r==null) throw new IllegalStateException("missing row piece "+at+" of "+head); } }
  private byte[] longCol(Rid at){ ByteArrayOutputStream o=new ByteArrayOutputStream(); while(at!=null){ Row r=rows.get(at); if(r==null) throw new IllegalStateException("missing column piece "+at);
      o.writeBytes(r.f[0].d); at=r.f.length>1?ptr(at.c,r.f[1]):null; } return o.toByteArray(); }

  /** Load every live record from a cleanly shut down container file. */
  void loadContainer(Path seg0,long c) throws IOException {
    byte[] b=Files.readAllBytes(seg0.resolve("c"+Long.toHexString(c)+".dat")); ByteBuffer bb=ByteBuffer.wrap(b); int ps=bb.getInt(109+8);
    if(ps<1024||ps>65536||bb.getShort(0)!=118) throw new IllegalStateException("container "+c+": page size "+ps+" fmt "+bb.getShort(0));
    for(int off=ps,pn=1; off+ps<=b.length; off+=ps,pn++){ if(bb.getShort(off)!=117||b[off+5]!=1) continue;
      if(b[off+4]!=0) ovfPages.add(new Page(c,pn));
      int slots=bb.getShort(off+14)&0xffff;
      for(int s=pn==1?1:0;s<slots;s++){ /* page 1 slot 0 is Derby's own heap control row */ int ro=bb.getShort(off+ps-8-6*(s+1))&0xffff; Row r=Row.read(new In(b,off+ro)); put(new Rid(c,pn,r.id),r); } } }
}
