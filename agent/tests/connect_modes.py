"""connect_modes.py <workdir> <classpath of the test classes and Derby>: the Debezium connector's modes and options, all against one agent. Needs sinks.sh and connect.sh up; BIN is the agent."""
import sys, os, subprocess, time, json, shutil, atexit, urllib.request, urllib.error
w, cp, port, run = os.path.abspath(sys.argv[1]), sys.argv[2], 7690, f'm{int(time.time())}'; REST = 'http://127.0.0.1:18083'; ok = True
shutil.rmtree(w, ignore_errors=True); os.makedirs(w); procs = []; atexit.register(lambda: [p.kill() for p in procs])
def rest(path, method='GET', body=None):
    try: r = urllib.request.urlopen(urllib.request.Request(REST+path, json.dumps(body).encode() if body is not None else None, {'Content-Type': 'application/json'}, method=method), timeout=40).read(); return json.loads(r) if r else None
    except urllib.error.HTTPError as e: return {'error': e.code, 'message': e.read().decode()}
db = subprocess.Popen(['java', f'-Dderby.stream.error.file={w}/derby.log', '-cp', cp, 'Sql', w+'/db', ';create=true'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding='utf-8'); procs.append(db); assert db.stdout.readline().startswith('READY')
def sql(*q):
    for x in q: db.stdin.write(x+'\n'); db.stdin.flush(); r = db.stdout.readline().strip(); assert r == 'OK', (x, r)
def agent():
    p = subprocess.Popen([os.environ['BIN'], 'run', w+'/c.toml'], stderr=open(w+'/agent.log', 'a')); procs.append(p)
    for _ in range(100):
        try: urllib.request.urlopen(f'http://127.0.0.1:{port}/health').read(); return p
        except Exception: time.sleep(.05)
    raise SystemExit('agent not ready: '+open(w+'/agent.log').read())
open(w+'/c.toml', 'w').write(f'[derby]\npath="{w}/db"\nstate_dir="{w}/state"\n[server]\nlisten="127.0.0.1:{port}"\ntoken="secret"\n')
sql('create table t(id int primary key, v varchar(50), secret varchar(20))', 'create table nokey(a int, b varchar(10))', 'create table other(id int primary key)', 'create table sig(id varchar(42) primary key, type varchar(32) not null, data varchar(2048))', "insert into t values(1,'one','x'),(2,'two','x'),(3,'three','x')", "insert into nokey values(7,'seven')", 'insert into other values(1)')
A = agent()
def cfg(name, **k): return {'name': f'{run}_{name}', 'connector.class': 'io.debezium.connector.derby.DerbyConnector', 'topic.prefix': f'{run}_{name}', 'derby.agent.url': f'http://127.0.0.1:{port}', 'derby.agent.token': 'secret', 'heartbeat.interval.ms': '500', 'topic.creation.default.replication.factor': '1', 'topic.creation.default.partitions': '1', **{a.replace('__', '.'): b for a, b in k.items()}}
def topics(name):
    "topic -> [(key, value)]"
    o = subprocess.run(['docker', 'exec', 'derbycdc-t-kafka', 'timeout', '7', '/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', 'localhost:9092', '--include', f'({run}_{name}\\..*|__debezium-heartbeat.{run}_{name})', '--from-beginning', '--property', 'print.key=true', '--property', 'null.literal=NULL'], capture_output=True, encoding='utf-8').stdout; o = o[:o.rfind('\n')+1]; r = {}
    for l in o.splitlines():
        k, v = l.split('\t', 1); k = json.loads(k); v = None if v == 'NULL' else json.loads(v); t = 'tx' if v and 'status' in v else 'heartbeat' if v and set(v) == {'ts_ms'} else v['source']['table'] if v else 'tombstone'; r.setdefault(t, []).append((k, v))
    return r
def state(name): r = rest(f'/connectors/{run}_{name}/status'); return (r.get('tasks') or [{}])[0].get('state'), (r.get('tasks') or [{}])[0].get('trace', '')
def until(f, secs=20):
    end = time.time()+secs
    while time.time() < end and not f(): time.sleep(.3)
    return f()
def check(what, good, seen=''):
    global ok; ok &= bool(good); print(('PASS ' if good else 'FAIL ')+what+('' if good else ': '+str(seen)[:900]), flush=True)
def errors(c): return {v['value']['name']: v['value']['errors'] for v in rest('/connector-plugins/DerbyConnector/config/validate', 'PUT', c)['configs'] if v['value']['errors']}
e = errors(cfg('x', derby__agent__url='http://127.0.0.1:1')); check('unreachable agent is reported when the connector is created', 'derby.agent.url' in e, e)
e = errors(cfg('x', derby__agent__token='wrong')); check('wrong token is reported when the connector is created', 'derby.agent.url' in e and 'token' in str(e).lower(), e)
e = errors({k: v for k, v in cfg('x').items() if k != 'derby.agent.url'}); check('missing agent address is reported', 'derby.agent.url' in e, e)
e = errors(cfg('x', snapshot__mode='sometimes')); check('unknown snapshot mode is reported', 'snapshot.mode' in e, e)
e = errors(cfg('x')); check('a good configuration has no errors', not e, e)
MODES = {'full': dict(provide__transaction__metadata='true', table__include__list='APP.T,APP.NOKEY,APP.SIG', column__exclude__list='APP.T.SECRET', signal__data__collection='APP.SIG'), 'nodata': dict(snapshot__mode='no_data'), 'only': dict(snapshot__mode='initial_only'), 'needed': dict(snapshot__mode='when_needed'), 'strict': {}, 'always': dict(snapshot__mode='always')}
for m, k in MODES.items(): r = rest(f'/connectors/{run}_{m}/config', 'PUT', cfg(m, **k)); check(f'{m} created', 'error' not in r, r)
until(lambda: all(state(m)[0] == 'RUNNING' for m in MODES)); time.sleep(4)
sql("insert into t values(4,'four','x')", 'begin', "update t set v='uno' where id=1", "insert into nokey values(8,'eight')", 'commit', 'delete from t where id=2'); time.sleep(3)
from concurrent.futures import ThreadPoolExecutor; ops = lambda t, name: [v['op'] for _, v in t.get(name, []) if v]
pool = ThreadPoolExecutor(3); t, t_nodata, t_only = pool.map(topics, ['full', 'nodata', 'only']); check('initial: copy, then changes', ops(t, 'T') == ['r', 'r', 'r', 'c', 'u', 'd'], t)
check('table filter', 'OTHER' not in t, list(t)); check('column filter', all('SECRET' not in (v['after'] or v['before']) for _, v in t.get('T', []) if v), t.get('T'))
check('delete is followed by a tombstone', [k for k, _ in t.get('tombstone', [])] == [{'ID': 2}], t.get('tombstone')); check('before image', [v['before'] for _, v in t.get('T', []) if v and v['op'] == 'u'] == [{'ID': 1, 'V': 'one'}], t.get('T'))
check('table without a key is keyed by row id', all(set(k) == {'_DERBY_ROWID'} for k, _ in t.get('NOKEY', [])) and ops(t, 'NOKEY') == ['r', 'c'], t.get('NOKEY'))
tx = [v for _, v in t.get('tx', [])]; ends = [v for v in tx if v['status'] == 'END']; check('transaction metadata', [v['event_count'] for v in ends] == [1, 2, 1] and [v['status'] for v in tx] == ['BEGIN', 'END']*3, tx); check('heartbeats', t.get('heartbeat'), list(t))
t = t_nodata; check('no_data: changes only', ops(t, 'T') == ['c', 'u', 'd'], t); t = t_only; check('initial_only: copy only', ops(t, 'T') == ['r', 'r', 'r'], t)
sql("insert into sig values('a1','execute-snapshot','{\"type\":\"BLOCKING\",\"data-collections\":[\"APP.T\"]}')"); time.sleep(7); sql("insert into t values(5,'five','x')"); time.sleep(3); t = topics('full')
check('copy on request through the signal table, then changes go on', ops(t, 'T') == ['r', 'r', 'r', 'c', 'u', 'd', 'r', 'r', 'r', 'c'] and ops(t, 'NOKEY') == ['r', 'c'], ops(t, 'T'))
rest(f'/connectors/{run}_always/restart?includeTasks=true', 'POST'); time.sleep(4); t = topics('always'); check('always: copied again after a restart', ops(t, 'T') == ['r', 'r', 'r', 'c', 'u', 'd', 'c', 'r', 'r', 'r', 'r'], ops(t, 'T'))
for m in ('needed', 'strict'): rest(f'/connectors/{run}_{m}/stop', 'PUT')
A.kill(); A.wait(); shutil.rmtree(w+'/state'); sql("insert into t values(6,'six','x')"); time.sleep(1.1); A = agent()
for m in ('needed', 'strict'): rest(f'/connectors/{run}_{m}/resume', 'PUT')
until(lambda: state('strict')[0] == 'FAILED'); s = state('strict'); check('agent state lost: a connector in the default mode stops and says what to do', s[0] == 'FAILED' and 'when_needed' in s[1], s); time.sleep(3)
s = state('needed'); t = topics('needed'); check('agent state lost: when_needed copies again', s[0] == 'RUNNING' and ops(t, 'T')[-5:] == ['r']*5, (s, ops(t, 'T')))
for m in MODES: rest(f'/connectors/{run}_{m}', 'DELETE')
print('RESULT', 'PASS' if ok else 'FAIL'); sys.exit(not ok)
