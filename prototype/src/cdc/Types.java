package cdc;
import java.math.*; import java.sql.*; import java.time.*; import java.util.*; import cdc.DerbyLog.In;
/** Derby column encodings -> Java values, and the Postgres type each lands in. */
final class Types {
  record Col(String name,String type,int prec,int scale){ 
    String pg(){ return switch(type){ case "INTEGER"->"integer"; case "BIGINT"->"bigint"; case "SMALLINT"->"smallint"; case "DOUBLE"->"double precision"; case "REAL"->"real"; case "BOOLEAN"->"boolean";
      case "DATE"->"date"; case "TIME"->"time"; case "TIMESTAMP"->"timestamp"; case "DECIMAL","NUMERIC"->"numeric("+prec+","+scale+")";
      case "CHAR","VARCHAR","LONG VARCHAR","CLOB"->"text"; case "BLOB","CHAR () FOR BIT DATA","VARCHAR () FOR BIT DATA","LONG VARCHAR FOR BIT DATA"->"bytea";
      default->throw new IllegalArgumentException("unsupported Derby type "+type+" on "+name); }; } }
  static Object decode(Col c,byte[] d){ if(d==null) return null; In in=new In(d);
    return switch(c.type){ case "INTEGER"->in.i32(); case "BIGINT"->in.i64(); case "SMALLINT"->(short)in.u16(); case "DOUBLE"->Double.longBitsToDouble(in.i64()); case "REAL"->Float.intBitsToFloat(in.i32()); case "BOOLEAN"->in.u8()!=0;
      case "DATE"->date(in.i32()); case "TIME"->time(in.i32(),0); case "TIMESTAMP"->LocalDateTime.of(date(in.i32()),time(in.i32(),in.i32()));
      case "DECIMAL","NUMERIC"->{ int s=in.u8(); yield new BigDecimal(new BigInteger(in.take(in.u8())),s); }
      case "CLOB"->{ long n=(long)in.u8()<<24|in.u8()<<16; in.u8(); n|=in.u16(); yield utf(d,5,n==0?eof(d):d.length); }
      case "CHAR","VARCHAR","LONG VARCHAR"->{ int n=in.u16(); yield utf(d,2,n==0?eof(d):2+n); }
      default->{ int h=in.u8(); int n=h==0xC0?in.i32():h==0xA0?in.u16():(h&0x80)!=0?h&31:-1; if(n<0){ in.p=4; n=d.length-4; } yield in.take(n); } }; }
  private static int eof(byte[] d){ int n=d.length; return n>=3&&d[n-3]==(byte)0xE0&&d[n-2]==0&&d[n-1]==0?n-3:n; }
  private static LocalDate date(int e){ return LocalDate.of(e>>>16,e>>>8&255,e&255); }
  private static LocalTime time(int e,int nanos){ return LocalTime.of(e>>>16&255,e>>>8&255,e&255,nanos); }
  private static String utf(byte[] d,int p,int end){ StringBuilder s=new StringBuilder(end-p); while(p<end){ int c=d[p++]&255; if(c<0x80)s.append((char)c); else if(c<0xE0)s.append((char)((c&31)<<6|d[p++]&63)); else {s.append((char)((c&15)<<12|(d[p++]&63)<<6|d[p++]&63));} } return s.toString(); }
}
