"""edge_test.py <workdir> <classpath of the test classes> <classpath of Derby> <classpath of Derby 10.4> [case...]: situations the chaos test does not reach. All cases run at once."""
import sys, os, subprocess, time, json, shutil, atexit, traceback, socket
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from lib import *; from concurrent.futures import ThreadPoolExecutor
root, own, new, old = os.path.abspath(sys.argv[1]), *sys.argv[2:5]; bin_ = os.environ['BIN']; procs = []; atexit.register(lambda: [p.kill() for p in procs])
TABLE = 'create table t(id int generated always as identity primary key, v varchar(2000))'
class Case:
    def __init__(s, name, port):
        s.w = f'{root}/{name}'; s.port = port; s.rep = Replica(); s.pos = None; s.log = ''; s.state = s.w+'/state'
        shutil.rmtree(s.w, ignore_errors=True); os.makedirs(s.w)
    def derby(s, attrs=';create=true', lib=None, *jvm):
        p = s.db = subprocess.Popen(['java', *jvm, f'-Dderby.stream.error.file={s.w}/derby.log', '-Dderby.storage.checkpointInterval=1000000', '-Dderby.storage.logSwitchInterval=100000', '-cp', own+':'+(lib or new), 'Sql', s.w+'/db', attrs], stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding='utf-8'); procs.append(p)
        l = p.stdout.readline(); assert l.startswith('READY'), l; return s
    def sql(s, *q):
        for x in q:
            s.db.stdin.write(x+'\n'); s.db.stdin.flush(); r = s.db.stdout.readline().strip(); assert r == 'OK', (x, r)
    def quit(s): s.db.stdin.write('quit\n'); s.db.stdin.flush(); s.db.wait()
    def agent(s, extra='', server='', wait=True):
        open(s.w+'/c.toml', 'w').write(f'[derby]\npath="{s.w}/db"\nstate_dir="{s.state}"\n{extra}\n[server]\nlisten="127.0.0.1:{s.port}"\n{server}\n'); s.a = subprocess.Popen([bin_, 'run', s.w+'/c.toml'], stderr=open(s.w+'/agent.log', 'a')); procs.append(s.a)
        for _ in range(300 if wait else 0):
            if s.a.poll() is not None: raise AssertionError('agent stopped: '+s.logs()[-400:])
            try: return s.get('/health')
            except Exception: time.sleep(.05)
        assert not wait, 'agent not ready'
    def logs(s): return open(s.w+'/agent.log').read()
    def stop(s): s.a.kill(); s.a.wait()
    def get(s, path, method='GET'): return http(f'http://127.0.0.1:{s.port}{path}', method).read()
    def status(s): return json.loads(s.get('/v1/status'))
    def follow(s):
        with http(f'http://127.0.0.1:{s.port}/v1/stream?slot=t&follow=false'+(f'&from={s.pos}' if s.pos else '')) as r:
            for l in r: s.rep.line(json.loads(l))
        s.pos = s.rep.pos; s.get(f'/v1/ack?slot=t&pos={s.pos}', 'POST')
    def same(s, secs=15):
        s.sql(f'dump {s.w}/dump.json'); end = time.time()+secs
        while True:
            s.follow(); bad = s.rep.compare(load(s.w+'/dump.json'))
            if not bad or time.time() > end: break
            time.sleep(.2)
        assert not bad, bad[:3]
    def code(s, path, method='GET', tok=None):
        try: return urllib.request.urlopen(urllib.request.Request(f'http://127.0.0.1:{s.port}{path}', method=method, headers={'Authorization': 'Bearer '+tok} if tok else {}), timeout=20).status
        except urllib.error.HTTPError as e: return e.code
def churn(c): c.sql('fill t 3000 500', 'update t set v=\'x\' where mod(id,7)=0', 'delete from t where mod(id,5)=0', *['call syscs_util.syscs_checkpoint_database()']*3)
def lost_logs(c):
    "agent down while Derby deletes logs it needed; the state is on another file system, so no hard links"
    c.state = f'/dev/shm/derbycdc-test-{os.getpid()}'; atexit.register(lambda: shutil.rmtree(c.state, ignore_errors=True))
    c.derby().sql(TABLE, 'fill t 2000 300'); c.agent(); c.same(); ret = c.status()['log_retention']; c.stop(); churn(c); c.agent(); c.same(); churn(c); c.same()
    st = c.status(); assert st['reimages'] >= 1, st; assert c.rep.ops.get('d', 0) > 100 and c.rep.ops['r'] < 2100, c.rep.ops; return f'retention "{ret}", reimages {st["reimages"]}, events {c.rep.ops}'
def kept_logs(c):
    "the same, with hard links: nothing is read again"
    c.derby().sql(TABLE, 'fill t 2000 300'); c.agent(); c.same(); ret = c.status()['log_retention']; c.sql('update t set v=\'seen\' where id=1'); c.same(); churn(c); c.same(); st = c.status(); assert st['reimages'] == 0, st; return f'retention "{ret}", reimages 0'
def restored_backup(c):
    "the database is replaced by an older copy of itself"
    c.derby().sql(TABLE, 'fill t 1000 100'); c.quit(); shutil.copytree(c.w+'/db', c.w+'/backup'); c.derby(''); c.sql('fill t 1500 100', 'delete from t where id<300'); c.agent(); c.same(); c.stop(); c.quit()
    shutil.rmtree(c.w+'/db'); shutil.copytree(c.w+'/backup', c.w+'/db'); c.derby(''); c.sql('update t set v=\'after restore\' where id=5'); c.agent(); c.same(); c.sql('insert into t(v) values(\'more\')'); c.same(); return f'events {c.rep.ops}'
def restored_live(c):
    "the same while the agent keeps running"
    c.derby().sql(TABLE, 'fill t 1000 100'); c.quit(); shutil.copytree(c.w+'/db', c.w+'/backup'); c.derby(''); c.sql('fill t 1500 100'); c.agent(); c.same(); c.quit()
    os.rename(c.w+'/db', c.w+'/gone'); shutil.copytree(c.w+'/backup', c.w+'/db'); c.derby(''); c.sql('update t set v=\'after restore\' where id=5'); time.sleep(1.5)
    if c.a.poll() is not None: c.agent()
    for _ in range(50):
        try: c.get('/health'); break
        except Exception: time.sleep(.1)
    c.same(); return f'reimages {c.status()["reimages"]}'
def big_transaction(c):
    "300 MB in one transaction, then as much rolled back"
    c.derby(';create=true', None, '-Xmx600m').sql(TABLE); c.agent('cache_mb=32'); c.follow(); peak = lambda: int(next(l for l in open(f'/proc/{c.a.pid}/status') if l.startswith('VmHWM')).split()[1])//1024
    c.sql('begin', 'fill t 150000 2000', 'commit', 'begin', 'fill t 100000 2000', 'rollback', 'insert into t(v) values(\'last\')'); n = 0; end = time.time()+60
    while n < 150001 and time.time() < end:
        with http(f'http://127.0.0.1:{c.port}/v1/stream?slot=t&follow=false&from={c.pos}') as r:
            for l in r:
                n += l.startswith(b'{"k":"row"')
                if l.startswith(b'{"k":"commit"') or l.startswith(b'{"k":"idle"'): c.pos = json.loads(l)['pos']
    assert n == 150001, n; assert peak() < 400, f'{peak()} MB'; return f'150001 rows, agent memory peaked at {peak()} MB'
def archive_mode(c):
    "Derby keeps every log; the agent removes those it and the backup no longer need"
    c.derby().sql(TABLE, f"call syscs_util.syscs_backup_database_and_enable_log_archive_mode('{c.w}/bk',0)"); c.agent('prune_archived_logs=true'); c.follow(); [churn(c) for _ in range(3)]; c.same(); time.sleep(3); churn(c); c.same(); n = len([f for f in os.listdir(c.w+'/db/log') if f.startswith('log') and f.endswith('.dat')]); c.quit(); c.derby(''); c.same(); last = max(int(f[3:-4]) for f in os.listdir(c.w+'/db/log') if f.startswith('log') and f.endswith('.dat')); assert n < last/2, (n, last); return f'{n} of {last} logs left, Derby restarts fine'
def upgrade(c):
    "a 10.4 database, followed, then upgraded in place to the new version"
    c.derby(';create=true', old).sql(TABLE, 'fill t 500 100'); c.agent(); c.same(); c.quit(); c.derby(';upgrade=true'); c.sql('update t set v=\'after upgrade\' where id<50', 'create table b(id int primary key, ok boolean)', 'insert into b values(1,true)')
    if c.a.poll() is not None: c.agent()
    c.same(); return f'reimages {c.status()["reimages"]}'
def security(c):
    "token, and no open port without one"
    c.derby().sql(TABLE); c.agent(server='token="secret"', wait=False); time.sleep(1); r = [c.code('/v1/tables'), c.code('/v1/tables', tok='wrong'), c.code('/v1/stream'), c.code('/v1/tables', tok='secret')]; assert r == [401, 401, 401, 200], r; c.stop()
    open(c.w+'/open.toml', 'w').write(f'[derby]\npath="{c.w}/db"\nstate_dir="{c.w}/s2"\n[server]\nlisten="0.0.0.0:{c.port}"\n'); p = subprocess.run([bin_, 'run', c.w+'/open.toml'], capture_output=True, text=True, timeout=10); assert p.returncode, p; return p.stderr.strip()[-120:]
def slot_expiry(c):
    "a consumer that stays away cannot fill the disk, and is told so"
    c.derby().sql(TABLE); c.agent('max_journal_mb=2'); c.follow(); p = c.pos; [c.sql('fill t 15000 2000') for _ in range(6)]; end = time.time()+20
    while 't' in c.status()['consumers'] and time.time() < end: time.sleep(.2)
    assert 't' not in c.status()['consumers']; code = c.code(f'/v1/stream?slot=t&from={p}'); assert code == 410, code; mb = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(c.state) for f in fs if 'journal' in d or 'journal' in f)>>20; c.pos = None; c.rep = Replica(); c.same(); assert c.code('/v1/slot?slot=t', 'DELETE') == 200 and 't' not in c.status()['consumers']; return f'410, journal {mb} MB'
def two_agents(c):
    "a second agent on the same state is refused"
    c.derby().sql(TABLE); c.agent(); open(c.w+'/2.toml', 'w').write(open(c.w+'/c.toml').read().replace(str(c.port), str(c.port+500))); p = subprocess.run([bin_, 'run', c.w+'/2.toml'], capture_output=True, text=True, timeout=10); assert p.returncode; return p.stderr.strip()[-120:]
def not_readable(c):
    "clear errors for a wrong path and for missing permission"
    c.derby().sql(TABLE); c.quit(); r = []
    try:
        for f in (lambda: c.w+'/nothing', lambda: (os.chmod(c.w+'/db/seg0', 0), c.w+'/db')[1]): p = subprocess.run([bin_, 'check', f()], capture_output=True, text=True, timeout=10); assert p.returncode == 1; r.append(p.stderr.strip()[-160:])
    finally: os.chmod(c.w+'/db/seg0', 0o755)
    return ' | '.join(r)
def checker_notices(c):
    "control: the comparison itself must fail on one wrong value and on one missing row"
    c.derby().sql(TABLE, 'fill t 50 20'); c.agent(); c.same(); t = load(c.w+'/dump.json'); n = 'APP.T'; t[n][7][1] += '!'; assert c.rep.compare(t); t = load(c.w+'/dump.json'); t[n].pop(); assert c.rep.compare(t); return 'both noticed'
CASES = [lost_logs, kept_logs, restored_backup, restored_live, big_transaction, archive_mode, upgrade, security, slot_expiry, two_agents, not_readable, checker_notices]
def run(i):
    f = CASES[i]; c = Case(f.__name__, 7900+i)
    try: return True, f'PASS {f.__name__}: {f(c)}'
    except BaseException as e: return False, f'FAIL {f.__name__} ({f.__doc__}): {repr(e)[:900]}\n     {traceback.extract_tb(e.__traceback__)[1:]}\n     agent log: {c.logs()[-500:] if os.path.exists(c.w+"/agent.log") else ""}'
want = [i for i, f in enumerate(CASES) if not sys.argv[5:] or f.__name__ in sys.argv[5:]]
with ThreadPoolExecutor(6) as e: r = list(e.map(run, want))
print('\n'.join(x for _, x in r)); sys.exit(not all(ok for ok, _ in r))
