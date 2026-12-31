"""e2e.py <java 25 home> [work dir]: runs sample pharmacies against a real gateway and compares every agreed value with Derby.
Start from this folder's parent after ./build.sh. Needs Docker, openssl, and a JAR of an old Derby release as OLD_DERBY for the format upgrade."""
import json, os, re, shutil, socket, subprocess, sys, tempfile, threading, time
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); JAVA = sys.argv[1]+'/bin/java'; W = sys.argv[2] if len(sys.argv) > 2 else tempfile.mkdtemp(prefix='pos-'); JAR = HERE+'/build/sample-pos.jar'
AGREED = {'APP.PRODUCT': 'ID NAME BARCODE', 'APP.SALE': 'ID SOLD_AT STATUS TOTAL', 'APP.SALE_ITEM': 'SALE_ID LINE_NO PRODUCT_ID QUANTITY BATCH_NO EXPIRY'}
SMALL = ['-Dderby.storage.checkpointInterval=1000000', '-Dderby.storage.logSwitchInterval=100000'] # many log files, soon
results = []; lock = threading.Lock()
def check(name, ok, detail=''):
    with lock: results.append(bool(ok)); print(('PASS  ' if ok else 'FAIL  ')+name+(f'  ({detail})' if detail else ''), flush=True)
def sh(*a, **k): return subprocess.run(a, check=True, capture_output=True, text=True, **k).stdout
def compose(*a): return sh('docker', 'compose', *a, cwd=HERE, env={**os.environ, 'CERTS': W+'/certs', 'TLS_CERT': '/certs/s.pem', 'TLS_KEY': '/certs/s.key'})
def sql(q): return compose('exec', '-T', 'db', 'psql', '-U', 'postgres', '-qAt', '-c', q).strip()
def wait(f, secs=30):
    end = time.time()+secs
    while time.time() < end:
        if f(): return True
        time.sleep(.2)
    return False
def certs():
    os.makedirs(W+'/certs', exist_ok=True); c = W+'/certs/'
    sh('openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2', '-subj', '/CN=Trial CA', '-keyout', c+'ca.key', '-out', c+'ca.pem')
    sh('openssl', 'req', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost', '-keyout', c+'s.key', '-out', c+'s.csr')
    open(c+'ext', 'w').write('subjectAltName=DNS:localhost,IP:127.0.0.1,IP:10.0.2.2\nbasicConstraints=CA:FALSE\n')
    sh('openssl', 'x509', '-req', '-in', c+'s.csr', '-CA', c+'ca.pem', '-CAkey', c+'ca.key', '-days', '2', '-extfile', c+'ext', '-out', c+'s.pem'); os.chmod(c+'s.key', 0o644)
class Link:
    "The pharmacy's internet connection, which can be cut."
    def __init__(s): s.up = True; s.open = []; s.srv = socket.create_server(('127.0.0.1', 0)); s.port = s.srv.getsockname()[1]; threading.Thread(target=s.run, daemon=True).start()
    def run(s):
        while True:
            c, _ = s.srv.accept()
            if not s.up: c.close(); continue
            try: d = socket.create_connection(('127.0.0.1', 28443))
            except OSError: c.close(); continue
            s.open += [c, d]
            for a, b in ((c, d), (d, c)): threading.Thread(target=s.pump, args=(a, b), daemon=True).start()
    def pump(s, a, b):
        try:
            while x := a.recv(65536): b.sendall(x)
        except OSError: pass
        for q in (a, b):
            try: q.shutdown(2)
            except OSError: pass
    def cut(s):
        s.up = False
        for c in s.open:
            try: c.shutdown(2)
            except OSError: pass
        s.open = []
class Pos:
    def __init__(s, site, port, template, release=1): s.site, s.port, s.release = site, port, release; s.dir = f'{W}/{site}'; s.db = s.dir+'/posdb'; s.link = Link(); os.makedirs(s.dir); shutil.copytree(template, s.db); s.token = compose('run', '--rm', '-T', 'gateway', 'enrol', site, 'Pharmacy '+site).strip().splitlines()[-1]; s.p = None
    def start(s, sync=True):
        env = {**os.environ, **({'WAREHOUSE_URL': f'https://localhost:{s.link.port}', 'WAREHOUSE_TOKEN': s.token} if sync else {})}
        s.p = subprocess.Popen([JAVA, '-Dderby.stream.error.file='+s.dir+'/derby.log', *SMALL, '-Dwarehouse.ca_file='+W+'/certs/ca.pem', '-jar', JAR, s.db, str(s.port), str(s.release)], env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=open(s.dir+'/pos.err', 'a'), text=True)
        s.ready = s.p.stdout.readline().strip()
        while s.ready and not s.ready.startswith('READY'): s.ready = s.p.stdout.readline().strip()
        assert s.ready, open(s.dir+'/pos.err').read()[-3000:]
    def do(s, c):
        s.p.stdin.write(c+'\n'); s.p.stdin.flush(); r = s.p.stdout.readline().strip(); assert r.startswith('OK'), r; return r[3:]
    def quit(s): s.p.stdin.write('quit\n'); s.p.stdin.flush(); s.p.wait(30)
    def kill(s): s.p.kill(); s.p.wait()
    def kill_agent(s): os.kill(s.agents()[0], 9)
    def agents(s): return [int(d) for d in os.listdir('/proc') if d.isdigit() and s.agent(d)]
    def agent(s, d):
        try: return s.dir+'/posdb.warehouse-sync/agent-' in open(f'/proc/{d}/cmdline').read()
        except OSError: return False
    def log(s): f = s.dir+'/posdb.warehouse-sync/agent.log'; return open(f).read() if os.path.exists(f) else ''
    def dump(s): s.do(f'dump {s.dir}/dump.tsv'); return open(s.dir+'/dump.tsv', encoding='utf-8').read()
    def truth(s):
        out = []
        for l in s.dump().splitlines():
            t, *c = l.rstrip('\n').split('\t'); c = dict(x.split('=', 1) for x in c)
            if t in AGREED: out.append((t, tuple((k, norm(k, None if c[k] == 'null' else c[k])) for k in AGREED[t].split() if k in c)))
        return sorted(out, key=str)
    def central(s):
        out = []
        for l in sql(f"select json_build_array(tbl, data) from current_row where site='{s.site}'").splitlines(): t, d = json.loads(l); out.append((t, tuple((k, norm(k, d[k])) for k in AGREED[t].split() if k in d)))
        return sorted(out, key=str)
    def same(s, name, secs=30):
        truth = s.truth(); t0 = time.time(); ok = wait(lambda: s.central() == truth, secs)
        check(f'{s.site}: {name}', ok, f'{len(truth)} rows equal' if ok else f'derby {len(truth)}, central {len(s.central())}; '+s.log()[-600:]); return ok
def norm(k, v): return None if v is None else re.sub(r'\.?0*$', '', str(v)) if k == 'SOLD_AT' else str(v)
def template(name, release=1):
    d = f'{W}/{name}/posdb'; os.makedirs(os.path.dirname(d)); p = subprocess.run([JAVA, f'-Dderby.stream.error.file={W}/{name}/derby.log', '-jar', JAR, d, '21500', str(release)], input='sell 300\nquit\n', capture_output=True, text=True, env={k: v for k, v in os.environ.items() if not k.startswith('WAREHOUSE')}); assert 'READY' in p.stdout, p.stderr[-2000:]; return d
def old_template():
    "A database in the format of an older Derby, made by that Derby."
    d = f'{W}/old/posdb'; os.makedirs(W+'/old'); src = open(HERE+'/sample-pos/src/main/java/pos/SamplePos.java').read(); q = re.findall(r'"(create table (?:PRODUCT|CUSTOMER|SALE|SALE_ITEM)\(.*?)"[,}]', src)
    q += ['create table SCHEMA_VERSION(V int)', 'insert into SCHEMA_VERSION values 1'] + [f"insert into PRODUCT(NAME,BARCODE,PRICE,STOCK) values('Old {i}','{i}',10,5)" for i in range(50)] + [f"insert into CUSTOMER(FULL_NAME,PHONE,INSURANCE_NO) values('PRIVATE-NAME-{i}','PRIVATE-PHONE-{i}','PRIVATE-INS-{i}')" for i in range(50)]
    T = HERE+'/../agent/tests/java/'; sh(JAVA+'c', '-nowarn', '-d', W+'/old', T+'Sql.java', T+'Dump.java')
    r = subprocess.run([JAVA, f'-Dderby.stream.error.file={W}/old/derby.log', '-cp', os.environ['OLD_DERBY']+':'+W+'/old', 'Sql', d, ';create=true'], input='\n'.join(q)+'\nquit\n', capture_output=True, text=True); assert 'ERR' not in r.stdout and 'READY' in r.stdout, r.stdout+r.stderr; return d
def format_of(db): b = open(db+'/log/log.ctrl', 'rb').read(); return int.from_bytes(b[16:20], 'big'), int.from_bytes(b[20:24], 'big')
def first(a):
    a.start(); print('      '+a.ready); a.same('first copy of the existing database')
    lat = []
    for _ in range(10):
        n = int(sql(f"select count(*) from current_row where site='{a.site}' and tbl='APP.SALE'")); t0 = time.time(); a.do('sell 1'); wait(lambda: int(sql(f"select count(*) from current_row where site='{a.site}' and tbl='APP.SALE'")) > n); lat.append(time.time()-t0)
    check(a.site+': a sale reaches the warehouse', max(lat) < 5, f'median {sorted(lat)[5]:.2f}s, slowest {max(lat):.2f}s')
    a.link.cut(); a.do('sell 400'); a.do("sql update SALE set STATUS='VOID' where ID<=20"); time.sleep(3); n = len(a.central()); check(a.site+': the POS keeps selling with no internet', n < len(a.truth())); a.link.up = True; a.same('catches up when the internet returns', 90)
    a.do("sql call SYSCS_UTIL.SYSCS_COMPRESS_TABLE('APP','SALE',0)"); a.do('sell 1500'); a.do("sql call SYSCS_UTIL.SYSCS_INPLACE_COMPRESS_TABLE('APP','SALE_ITEM',1,1,1)"); a.do('sell 20'); a.same('tables compacted while selling')
    a.do('sql delete from SALE_ITEM where SALE_ID=5'); a.do('sql delete from SALE where ID=5'); a.same('a deleted sale'); check(a.site+': the warehouse still knows about the deleted sale', sql(f"select count(*) from history where site='{a.site}' and tbl='APP.SALE' and op='d' and data->>'ID'='5'") == '1')
    x = a.agents(); a.kill(); check(a.site+': agent stops when the POS is killed', x and wait(lambda: not a.agents(), 10)); a.start(); a.do('sell 50'); a.same('continues after the POS was killed')
    a.do('sell 1'); a.kill_agent(); a.do('sell 50'); a.same('the library restarts a killed agent', 40)
    check(a.site+': no full copy was needed for any of this', a.log().count('snapshot of') == 1, 'one snapshot in the log')
    missing = lambda: sql(f"select string_agg(tbl||'.'||col, ' ' order by col) from missing_column where site='{a.site}'")
    check(a.site+': warehouse sees which agreed columns release 1 lacks', missing() == 'APP.SALE_ITEM.BATCH_NO APP.SALE_ITEM.EXPIRY', missing())
    a.quit(); a.release = 2; a.start(); a.do('sell 20'); a.same('POS upgraded, migration adds two agreed columns', 60); check(a.site+': nothing is missing after the upgrade', missing() == '')
    a.quit(); a.release = 3; a.start(); a.do('sql update SALE set TOTAL=1 where ID=10'); check(a.site+': a migration that renames an agreed column is reported', wait(lambda: missing() == 'APP.SALE.STATUS', 60), missing())
    return a
def second(t, old):
    b = Pos('huye-07', 21528, t); b.start(); b.same('first copy, from the same ready-made database'); b.quit()
    shutil.copytree(b.db, b.dir+'/backup'); b.start(); b.do('sell 80'); b.same('sales after the backup'); b.quit(); shutil.rmtree(b.db); shutil.copytree(b.dir+'/backup', b.db); b.start(); b.do('sell 3'); b.same('database restored from a backup', 60)
    c = Pos('huye-07b', 21529, t); c.token = b.token; c.start(); check('huye-07: a second computer with the same token is refused', wait(lambda: 'another computer' in c.log()), ); c.quit(); b.do('sell 3'); b.same('is not disturbed by it')
    if old:
        d = Pos('musanze-03', 21530, old); f = format_of(d.db); d.start(); check('musanze-03: Derby upgraded the old file format in place', format_of(d.db) == (10, 14) and f != (10, 14), f'{f[0]}.{f[1]} to 10.14'); d.do('sell 30'); d.same('database upgraded from an old format'); d.quit()
    else: check('format upgrade: skipped, OLD_DERBY is not set', False)
    return b
def main():
    certs(); compose('down', '-v'); compose('up', '-d'); t = template('template'); old = os.environ.get('OLD_DERBY') and old_template(); wait(lambda: subprocess.run(['curl', '-sf', '--cacert', W+'/certs/ca.pem', 'https://localhost:28443/healthz']).returncode == 0)
    out = {}; errs = []
    def run(n, f, *a):
        try: out[n] = f(*a)
        except Exception as e: import traceback; errs.append(e); check(f'{n} group ended early', False, traceback.format_exc()[-1500:])
    ts = [threading.Thread(target=run, args=x) for x in (('a', lambda: first(Pos('kigali-01', 21527, t))), ('b', second, t, old))]; [x.start() for x in ts]; [x.join() for x in ts]
    dump = compose('exec', '-T', 'db', 'pg_dump', '-U', 'postgres', '--clean', '--if-exists'); check('customer data is nowhere in the warehouse', 'PRIVATE' not in dump and 'Médicament' in dump, f'searched a {len(dump)//1024} KiB dump')
    if b := out.get('b'):
        b.do('sell 40'); b.same('before the warehouse is damaged'); subprocess.run(['docker', 'compose', 'exec', '-T', 'db', 'psql', '-U', 'postgres', '-q'], input=dump, text=True, cwd=HERE, capture_output=True, check=True); b.do('sell 1'); b.same('warehouse restored from its own older backup', 60)
        for q in open(HERE+'/gateway/example-views.sql').read().split(';\n'): q.strip() and sql(q)
        n = sql('select count(*) from dispensed'); check('example views answer', int(n) > 0, n+' dispensed lines'); print(compose('exec', '-T', 'db', 'psql', '-U', 'postgres', '-c', 'select * from site_status order by id'))
    for p in out.values(): p.quit()
    if not errs and all(results) and 'KEEP' not in os.environ: compose('down', '-v'); shutil.rmtree(W)
    print(f'{sum(results)} of {len(results)} passed' + ('' if all(results) else f'; files kept in {W}')); sys.exit(not all(results))
if __name__ == '__main__': main()
