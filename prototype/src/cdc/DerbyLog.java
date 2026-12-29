package cdc;
import java.io.*; import java.nio.*; import java.nio.channels.*; import java.nio.file.*;

/** Tails Derby's log/logN.dat files from outside the owning JVM. Frame: [int len][long lsn][len bytes][int len]. LSN = fileNo<<32 | offset. */
final class DerbyLog implements Closeable {
  static final int INSERT=103, DELETE=101, UPDATE=108, UPDATE_FIELD=109, PURGE=106, COPY_ROWS=210, INIT_PAGE=241, END=102;
  static final int G_CLR=4, G_COMMIT=0x10;
  /** One decoded log record. xid is -1 when absent; container is -1 for non-page operations. */
  static final class Rec { long lsn, xid=-1, container=-1, page, undoLsn; int group, op, recId, fieldId, initFlag; int[] recIds; In data;
    boolean clr(){return (group&G_CLR)!=0;} boolean commit(){return (group&G_COMMIT)!=0;} }

  final Path dir; long file, pos; private FileChannel ch; private ByteBuffer buf=ByteBuffer.allocate(1<<20); private long bufAt=-1;
  DerbyLog(Path dir,long lsn) throws IOException { this.dir=dir; file=lsn>>>32; pos=lsn&0x7fffffffL; open(); }
  static Path path(Path dir,long n){ return dir.resolve("log"+n+".dat"); }
  private void open() throws IOException { if(ch!=null)ch.close(); ch=FileChannel.open(path(dir,file),StandardOpenOption.READ); bufAt=-1; }
  long lsn(){ return file<<32|pos; }

  private boolean have(int n) throws IOException {               // ensure n bytes at pos are buffered
    if(bufAt>=0 && pos>=bufAt && pos+n<=bufAt+buf.limit()) return true;
    if(n>buf.capacity()) buf=ByteBuffer.allocate(n*2);
    buf.clear(); bufAt=pos; while(buf.hasRemaining()){ int r=ch.read(buf,bufAt+buf.position()); if(r<=0)break; } buf.flip();
    return buf.limit()>=n;
  }
  private boolean nextExists() throws IOException {
    Path p=path(dir,file+1); if(!Files.exists(p)||Files.size(p)<24) return false;
    try(DataInputStream d=new DataInputStream(Files.newInputStream(p))){ return d.readInt()==128 && d.readInt()>=0 && d.readLong()==file+1; }
  }
  private boolean gap() throws IOException { if(Files.exists(path(dir,file+1))) return false; try(var l=Files.list(dir)){ return l.map(p->p.getFileName().toString()).filter(n->n.matches("log\\d+\\.dat")).anyMatch(n->Long.parseLong(n.substring(3,n.length()-4))>file+1); } }
  /** Next complete record, or null when caught up with the writer. */
  Rec next() throws IOException {
    for(;;){
      Rec r=tryRead(); if(r!=null) return r;
      boolean switched=nextExists(); bufAt=-1;                   // re-read after seeing the next file: the last write to this file precedes it
      r=tryRead(); if(r!=null) return r;
      if(!switched){ if(gap()) throw new IllegalStateException("log"+(file+1)+".dat is gone but later log files exist: changes were lost, re-snapshot required"); return null; }
      file++; pos=24; open();
    }
  }
  private Rec tryRead() throws IOException {
    if(!have(16)) return null;
    int o=(int)(pos-bufAt), len=buf.getInt(o); if(len<=0) return null;
    if(buf.getLong(o+4)!=lsn()) return null;
    if(!have(len+16)) return null; o=(int)(pos-bufAt);
    if(buf.getInt(o+12+len)!=len) return null;                    // torn: writer is mid-append
    byte[] b=new byte[len]; buf.get(o+12,b);
    Rec r=parse(lsn(),b); pos+=len+16; return r;
  }
  static Rec parse(long lsn,byte[] b){
    In in=new In(b); Rec r=new Rec(); r.lsn=lsn;
    int f=in.u16(); if(f!=129) throw new IllegalStateException("not a log record: fmt "+f+" at "+str(lsn));
    r.group=in.cint();
    int x=in.u16(); if(x==147) r.xid=in.clong(); else if(x!=0) throw new IllegalStateException("xid fmt "+x);
    r.op=in.u16();
    if(r.clr()){ r.undoLsn=ByteBuffer.wrap(b).getLong(b.length-8); return r; }
    switch(r.op){
      case INSERT: case DELETE: case UPDATE: case UPDATE_FIELD: case PURGE: case COPY_ROWS: case INIT_PAGE: break;
      default: return r; }
    in.clong(); r.container=in.clong(); r.page=in.clong(); in.clong();
    switch(r.op){
      case INSERT: case DELETE: case UPDATE_FIELD:
        r.recId=in.cint(); if(in.u16()!=0){ r.container=-1; return r; }  // logical undo present => B-tree, not a heap row
        in.cint(); if(r.op==UPDATE_FIELD) r.fieldId=in.cint(); else in.u8(); break;
      case UPDATE: in.cint(); r.recId=in.cint(); break;
      case PURGE: in.cint(); r.recIds=new int[in.cint()]; for(int i=0;i<r.recIds.length;i++) r.recIds[i]=in.cint(); break;
      case COPY_ROWS: { int n=in.cint(); in.cint(); r.recIds=new int[n]; for(int i=0;i<n;i++){ r.recIds[i]=in.cint(); in.cint(); } break; }
      case INIT_PAGE: in.cint(); r.initFlag=in.cint(); return r; }
    int opt=in.i32(); if(opt!=b.length-in.p) throw new IllegalStateException("optional length "+opt+" != "+(b.length-in.p)+" op "+r.op+" at "+str(lsn));
    r.data=in; return r;
  }
  static String str(long l){ return (l>>>32)+":"+(l&0x7fffffffL); }
  public void close() throws IOException { ch.close(); }

  /** Byte cursor with Derby's CompressedNumber encodings. */
  static final class In { final byte[] b; int p; In(byte[] b){this.b=b;} In(byte[] b,int p){this.b=b;this.p=p;}
    int u8(){return b[p++]&255;} int u16(){return u8()<<8|u8();} int i32(){return u16()<<16|u16();} long i64(){return (long)i32()<<32|(i32()&0xffffffffL);}
    int cint(){ int v=u8(); if(v<0x40)return v; if(v<0x80)return (v&0x3f)<<8|u8(); return (v&0x7f)<<24|u8()<<16|u16(); }
    long clong(){ int v=u8(); if(v<0x40)return v<<8|u8(); if(v<0x80)return (long)(v&0x3f)<<24|u8()<<16|u16();
      long r=v&0x7f; for(int i=0;i<7;i++) r=r<<8|u8(); return r; }
    byte[] take(int n){ byte[] r=java.util.Arrays.copyOfRange(b,p,p+n); p+=n; return r; } }
}
