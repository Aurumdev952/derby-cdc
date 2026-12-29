"""peerdb_test.py <workdir> <classpath> <port>: every Derby type through PeerDB into ClickHouse and Postgres: initial copy, live changes,
a worker killed mid-stream, a new column. Needs sinks.sh up and peerdb.sh up. Compares every value with Derby's own dump."""
import sys, os, subprocess, time, json, shutil, atexit, re
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from lib import *; import check_sinks as cs; from concurrent.futures import ThreadPoolExecutor
w, cp, port = os.path.abspath(sys.argv[1]), sys.argv[2], sys.argv[3]; bin_ = os.environ['BIN']; run = f'r{int(time.time())}'; API = 'http://127.0.0.1:55488'
gate = 'derbycdc-t-agent' # in a container, so that no firewall sits between PeerDB and the agent; BIN must be the static build
def api(path, body=None):
    try: return json.load(urllib.request.urlopen(urllib.request.Request(API+path, body and json.dumps(body).encode(), {'Content-Type': 'application/json'}), timeout=60))
    except urllib.error.HTTPError as e: raise SystemExit(f'{path}: {e.read().decode()[:1500]}')
shutil.rmtree(w, ignore_errors=True); os.makedirs(w); os.chdir(w)
db = subprocess.Popen(['java', '-cp', cp, 'TypesDb', w+'/db'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding='utf-8')
while not (l := db.stdout.readline()).startswith('READY'): assert l, 'derby died'
def cmd(c):
    db.stdin.write(c+'\n'); db.stdin.flush(); r = db.stdout.readline().strip(); r == 'OK' or print('  FAIL', c, r)
open('c.toml', 'w').write(f'[derby]\npath="{w}/db"\nstate_dir="{w}/state"\n[server]\nlisten="0.0.0.0:{port}"\ntoken="peerdb-test-token"\n')
rm = lambda: subprocess.run(['docker', 'rm', '-f', gate], capture_output=True); rm(); atexit.register(rm)
subprocess.run(['docker', 'run', '-d', '--name', gate, '--label', 'derbycdc-t', '--network', 'derbycdc-t', '-u', f'{os.getuid()}:{os.getgid()}', '-p', f'127.0.0.1:{port}:{port}', '-v', f'{w}:{w}', '-v', f'{bin_}:/derbycdc:ro', '-w', w, 'postgres:17-alpine', '/derbycdc', 'run', 'c.toml'], check=True, capture_output=True)
def agent(path): return json.load(urllib.request.urlopen(urllib.request.Request(f'http://127.0.0.1:{port}{path}', headers={'Authorization': 'Bearer peerdb-test-token'}), timeout=10))
for _ in range(100):
    try: tables = agent('/v1/tables'); break
    except Exception: time.sleep(.1)
assert len(tables) > 20, tables
dst = {f"{t['schema']}.{t['name']}": 't_'+re.sub(r'\W', '_', t['name'].lower(), flags=re.A) for t in tables if t['schema'] != 'my.schema'}
cs.PG('postgres', f'create database {run};'); cs.CH(f'create database {run}')
for name, ty, cfg in (('derby', 'DERBY', {'derby_config': {'url': f'http://{gate}:{port}', 'token': 'peerdb-test-token'}}), ('ch', 'CLICKHOUSE', {'clickhouse_config': {'host': 'derbycdc-t-ch', 'port': 9000, 'user': 'default', 'password': 'cdc', 'database': run, 'disable_tls': True}}), ('pg', 'POSTGRES', {'postgres_config': {'host': 'derbycdc-t-pg', 'port': 5432, 'user': 'postgres', 'password': 'cdc', 'database': run}})):
    r = api('/v1/peers/create', {'peer': {'name': f'{run}_{name}', 'type': ty, **cfg}, 'allow_update': True}); assert r.get('status') == 'CREATED', r
SINKS = os.environ.get('ONLY', 'ch,pg').split(',')
for d in SINKS: api('/v1/flows/cdc/create', {'connection_configs': {'flow_job_name': f'{run}_{d}_m', 'source_name': f'{run}_derby', 'destination_name': f'{run}_{d}', 'table_mappings': [{'source_table_identifier': s, 'destination_table_identifier': t if d == 'ch' else 'public.'+t} for s, t in dst.items()], 'max_batch_size': 100000, 'idle_timeout_seconds': 5, 'do_initial_snapshot': True, 'snapshot_num_rows_per_partition': 250000, 'snapshot_max_parallel_workers': 2, 'snapshot_num_tables_in_parallel': 8, 'env': {'PEERDB_NULLABLE': 'true'}, 'soft_delete_col_name': '' if d == 'pg' else '_peerdb_is_deleted', 'synced_at_col_name': '_peerdb_synced_at'}})
def ch_rows(t):
    e = lambda s: '`'+s.replace('`', '\\`')+'`'; ex = [f"base64Encode({e(c['name'])})" if c['type'] in cs.Y else f"toString({e(c['name'])})" if c['type'] in ('date', 'timestamp', 'time') else e(c['name']) for c in t['columns']]
    try: r = [json.loads(l) for l in cs.CH(f"select {','.join(ex)} from {run}.{e(dst[t['schema']+'.'+t['name']])} final where _peerdb_is_deleted=0 format JSONCompactEachRow").split('\n') if l]
    except urllib.error.HTTPError as x: return x.read().decode()[:300]
    for row in r:
        for i, c in enumerate(t['columns']):
            if c['type'] == 'decimal' and row[i] is not None: row[i] = f"{__import__('decimal').Decimal(row[i]):.{c['scale']}f}"
            if c['type'] == 'time' and row[i]: row[i] = row[i].split('.')[0][-8:]
    return r
def pg_rows(t):
    q = '"'; ex = []
    for c in t['columns']: n = q+c['name'].replace(q, q*2)+q; ty = c['type']; ex.append(f"replace(encode({n},'base64'),E'\\n','')" if ty in cs.Y else f"to_char({n},'YYYY-MM-DD HH24:MI:SS.US')" if ty == 'timestamp' else f'{n}::text' if ty in ('decimal', 'date', 'time') else n)
    r = cs.PG(run, 'select json_build_array('+','.join(ex[:90])+')'+''.join(f'::jsonb||json_build_array({",".join(ex[i:i+90])})::jsonb' for i in range(90, len(ex), 90))+f' from public."{dst[t["schema"]+"."+t["name"]]}";')
    return r.stderr[:300] if r.stderr else [json.loads(l) for l in r.stdout.split('\n') if l.startswith('[')]
def compare(d):
    truth = load('dump.json'); bad = []
    for t in agent('/v1/tables'):
        n = t['schema']+'.'+t['name']
        if n not in dst: continue
        ty = [c['type'] for c in t['columns']]; cut = -1 if t['row_id'] else None; got = {'ch': ch_rows, 'pg': pg_rows}[d](t)
        if isinstance(got, str): bad.append(f'{d} {n}: {got}'); continue
        # PeerDB's ClickHouse normalizer turns a NULL binary value of a live change into an empty one, for every source (normalize_query.go).
        blank = lambda v, y: '' if d == 'ch' and v is None and y in cs.Y else v
        key = lambda r: json.dumps(r, sort_keys=True); x = sorted(key([blank(cs.expect(v, y, d), y) for v, y in zip(r, ty)]) for r in truth.get(n, [])); y = sorted(key([float(v) if y in ('real', 'double') and v is not None else blank(v, y) for v, y in zip(r, ty)][:cut]) for r in got)
        if x != y: bad.append(f'{d} {n}: derby {len(x)}, dest {len(y)} {[(p[:200], q[:200]) for p, q in zip(x, y) if p != q][:1]}')
    return bad
ok = True
def check(what, secs=60):
    global ok; cmd(f'dump {w}/dump.json')
    def one(d):
        end = time.time()+secs; t0 = time.time()
        while (bad := compare(d)) and time.time() < end: time.sleep(1)
        return d, bad, time.time()-t0
    with ThreadPoolExecutor() as pool:
        for d, bad, t in pool.map(one, SINKS): ok &= not bad; print(f'{"FAIL" if bad else "PASS"} {d} {what}: {len(dst)} tables after {t:.0f}s', flush=True); [print('   ', b[:500], flush=True) for b in bad[:9]]
check('initial copy', 25); cmd('mutate'); check('live changes', 25)
if ok and '-n' not in sys.argv:
    subprocess.run(['docker', 'kill', 'derbycdc-t-worker'], capture_output=True); cmd("update t_varchar set v='while the worker was down' where id=1"); cmd('alter table t_varchar add column extra decimal(9,2)'); cmd('update t_varchar set extra=12.5 where id=1'); subprocess.run(['docker', 'start', 'derbycdc-t-worker'], capture_output=True); check('worker killed, column added', 330)
if '-k' in sys.argv: print('KEEP', run); time.sleep(3600)
for d in SINKS: api('/v1/mirrors/state_change', {'flow_job_name': f'{run}_{d}_m', 'requested_flow_state': 'STATUS_TERMINATING', 'drop_mirror_stats': True})
for _ in range(120):
    left = [c for c in agent('/v1/status')['consumers'] if run in c]
    if not left: break
    time.sleep(1)
ok &= not left; print('PASS slots dropped with the mirrors' if not left else f'FAIL slots left: {left}')
db.stdin.write('quit\n'); db.stdin.close(); db.wait(); print('RESULT', 'PASS' if ok else 'FAIL'); sys.exit(not ok)
