import java.io.*; import java.sql.*; import java.util.*;
/** Sql <dbDir> [url attributes]: runs SQL lines from stdin on an embedded Derby. Also: begin, commit, rollback, fill <table> <rows> <width>, dump <file>, quit. */
public final class Sql {
  public static void main(String[] a) throws Exception {
    Connection c=DriverManager.getConnection("jdbc:derby:"+a[0]+(a.length>1?a[1]:"")); Statement s=c.createStatement(); System.out.println("READY"); BufferedReader in=new BufferedReader(new InputStreamReader(System.in,"UTF-8")); String l; Random g=new Random(5);
    while((l=in.readLine())!=null&&!l.equals("quit")) try{ String[] w=l.split(" ");
      switch(w[0]){ case "begin": c.setAutoCommit(false); break; case "commit": c.commit(); c.setAutoCommit(true); break; case "rollback": c.rollback(); c.setAutoCommit(true); break; case "dump": Dump.dump(c,w[1]); break;
        case "fill": { boolean auto=c.getAutoCommit(); c.setAutoCommit(false); int width=Integer.parseInt(w[3]); try(PreparedStatement p=c.prepareStatement("insert into "+w[1]+"(v) values(?)")){ for(int i=0;i<Integer.parseInt(w[2]);i++){ char[] b=new char[width]; for(int j=0;j<width;j++) b[j]=(char)('a'+g.nextInt(26)); p.setString(1,new String(b)); p.addBatch(); if(i%1000==999) p.executeBatch(); } p.executeBatch(); } if(auto){ c.commit(); c.setAutoCommit(true);} break; }
        default: s.execute(l); } System.out.println("OK"); }catch(Throwable e){ System.out.println("ERR "+e); }
    try{ DriverManager.getConnection("jdbc:derby:;shutdown=true"); }catch(SQLException e){} }
}
