"""chaos.py <workdir> <classpath> <port> <seed> [seconds] [ddl]: random workload while the agent and Derby are kill -9'd.
The consumer checks every before image, that money is conserved at every commit, and finally every row against Derby."""
import sys, os, subprocess, time, json, random, shutil, atexit, threading
sys.path.insert(0, os.path.dirname(__file__)); from lib import *
w, cp, port, seed = os.path.abspath(sys.argv[1]), sys.argv[2], sys.argv[3], int(sys.argv[4]); secs = int(sys.argv[5]) if len(sys.argv) > 5 else 20; ddl = 'ddl' in sys.argv; g = random.Random(seed)
bin_ = os.environ.get('BIN', os.path.join(os.path.dirname(os.path.abspath(__file__)), '../target/release/derbycdc')); extra = os.environ.get('EXTRA', '')
shutil.rmtree(w, ignore_errors=True); os.makedirs(w); os.chdir(w); procs = []; atexit.register(lambda: [p.kill() for p in procs])
def app(n, s):
    p = subprocess.Popen(['java', '-Xmx700m', f'-Dseed={seed*10+n}', f'-Dddl={str(ddl).lower()}', '-Dderby.locks.waitTimeout=1', '-Dderby.locks.deadlockTimeout=1', '-Dderby.storage.checkpointInterval=2000000', '-Dderby.storage.logSwitchInterval=1000000', '-Dderby.infolog.append=true', '-cp', cp, 'App', w+'/db', str(s), '6'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding='utf-8'); procs.append(p)
    assert p.stdout.readline().startswith('READY'); return p
SINKS = os.environ.get('SINKS') and os.environ['SINKS']+str(seed)
if SINKS: import check_sinks as cs; cs.setup(SINKS)
open('c.toml', 'w').write(f'[derby]\npath="{w}/db"\nstate_dir="{w}/state"\n{extra}\n[server]\nlisten="127.0.0.1:{port}"\n'+(cs.config(SINKS) if SINKS else ''))
def agent(): p = subprocess.Popen([bin_, 'run', 'c.toml'], stderr=open('agent.log', 'a')); procs.append(p); return p
os.makedirs(w+'/allwal')
def keep_logs():
    while True:
        try:
            for f in os.listdir(w+'/db/log'):
                if f.endswith('.dat') and not os.path.exists(f'{w}/allwal/{f}'): os.link(f'{w}/db/log/{f}', f'{w}/allwal/{f}')
        except OSError: pass
        time.sleep(.03)
threading.Thread(target=keep_logs, daemon=True).start()
stopping = False; rep = Replica(); sums = set(); why = []; resnap = 0; last = [time.time()]
class Money(Replica): pass
def consume():
    global resnap, rep
    pos = None
    while not stopping:
        try:
            with http(f'http://127.0.0.1:{port}/v1/stream?slot=t'+(f'&from={pos}' if pos else '')) as r:
                batch = []
                for l in r:
                    m = json.loads(l)
                    if m['k'] == 'idle' and stopping: return
                    batch.append(m)
                    if m['k'] in ('commit', 'snapshot_end', 'idle'):
                        for b in batch: rep.line(b)
                        batch_ = batch; batch = []; pos = rep.pos; last[0] = time.time() if m['k'] == 'commit' else last[0]
                        if 'APP.ACCOUNTS' in rep.rows: t_ = sum(x[1] for x in rep.rows['APP.ACCOUNTS'].values()); (t_ != 200000 and t_ not in sums and why.append((t_, [json.dumps(b)[:200] for b in batch_ if b.get('t') is None or rep.defs[b['t']]['name'] == 'ACCOUNTS'][:8]))); sums.add(t_)
                        if rep.n % 7 == 0: http(f'http://127.0.0.1:{port}/v1/ack?slot=t&pos={pos}', 'POST')
        except urllib.error.HTTPError as e:
            if e.code == 410: print('position gone, new snapshot'); resnap += 1; rep = Replica(); pos = None
        except Exception: pass
        time.sleep(.05)
P = app(0, secs*3); time.sleep(1); A = agent(); SINKS and threading.Thread(target=cs.connect, args=(SINKS, port), daemon=True).start(); t = threading.Thread(target=consume, daemon=True); t.start()
ka = kd = 0; end = time.time()+secs; n = 1
while time.time() < end:
    time.sleep(g.uniform(.3, 3))
    if g.random() < .7: A.kill(); A.wait(); ka += 1; time.sleep(g.choice([0, 0, 1.5])); A = agent()
    else: P.kill(); P.wait(); kd += 1; time.sleep(g.choice([0, .5])); P = app(n, secs*3); n += 1
    if A.poll() is not None: break
P.kill(); P.wait(); P = app(n, 2); done = P.stdout.readline().strip()
P.stdin.write(f'dump {w}/dump.json\n'); P.stdin.flush(); P.stdout.readline()
q = time.time()
while time.time()-last[0] < 2.5 and time.time()-q < 40: time.sleep(.1)
stopping = True; t.join(5); truth = load('dump.json'); bad = rep.compare(truth)
if sums != {200000}: bad.append(f'money not conserved: {why[:2]}')
st = json.load(http(f'http://127.0.0.1:{port}/v1/status')) if A.poll() is None else bad.append('agent died: '+open('agent.log').read()[-600:]) or {}
if SINKS: bad += cs.wait('dump.json', port, SINKS, secs=int(os.environ.get('WAIT', 25)))
if resnap: bad.append(f'{resnap} forced snapshots')
P.stdin.write('quit\n'); P.stdin.flush()
print(f'{"FAIL" if bad else "PASS"} seed {seed}: {rep.n} events {rep.ops}, {sum(map(len, truth.values()))} rows in {len(truth)} tables, killed agent x{ka} derby x{kd}, reimages now {st.get("reimages")}; last app: {done}'); [print('   ', b[:500]) for b in bad[:6]]
sys.exit(bool(bad))
