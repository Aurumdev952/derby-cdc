"""bench.py <workdir on a real disk> <classpath> [rows]: speed, delay, memory and the cost to Derby. BIN is the agent. Needs sinks.sh up."""
import sys, os, subprocess, time, json, shutil, atexit, urllib.request, threading, re
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); os.environ.setdefault('ONLY', 'pg,ch,kafka'); import check_sinks as cs
w, cp, rows, port = os.path.abspath(sys.argv[1]), sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 1000000, 7680; procs = []; atexit.register(lambda: [p.kill() for p in procs])
shutil.rmtree(w, ignore_errors=True); os.makedirs(w); url = f'http://127.0.0.1:{port}'
def java(*a): r = subprocess.run(['java', '-Xmx1g', '-Dderby.storage.pageCacheSize=20000', f'-Dderby.stream.error.file={w}/derby.log', '-cp', cp, 'Bench', w+'/db', *map(str, a)], capture_output=True, text=True); assert not r.returncode, r.stderr[-800:]; return r.stdout.strip()
def status(): return json.loads(urllib.request.urlopen(url+'/v1/status', timeout=5).read())
def agent(sinks=''):
    open(w+'/c.toml', 'w').write(f'[derby]\npath="{w}/db"\nstate_dir="{w}/state"\n[server]\nlisten="127.0.0.1:{port}"\n{sinks}'); p = subprocess.Popen([os.environ['BIN'], 'run', w+'/c.toml'], stderr=open(w+'/agent.log', 'a')); procs.append(p); return p
def ready(t0):
    while True:
        try:
            if status()['ready']: return time.time()-t0
        except Exception: pass
        time.sleep(.01)
def mem(p): d = dict(l.split(':', 1) for l in open(f'/proc/{p.pid}/status')); return int(d['VmHWM'].split()[0])//1024
def cpu(p): f = open(f'/proc/{p.pid}/stat').read().rsplit(')', 1)[1].split(); return (int(f[11])+int(f[12]))/os.sysconf('SC_CLK_TCK')
def say(k, v): print(f'{k:<46} {v}', flush=True)
t = time.time(); java('load', rows); size = sum(e.stat().st_size for e in os.scandir(w+'/db/seg0'))/1e6; say('Derby load', f'{rows} rows, {size:.0f} MB, {time.time()-t:.0f} s')
t = time.time(); a = agent(); s = ready(t); say('agent first image', f'{s:.1f} s, {rows/s:,.0f} rows/s')
t = time.time(); n = subprocess.run(['curl', '-sN', url+'/v1/stream?slot=b&follow=false'], capture_output=True).stdout.count(b'{"k":"row"'); s = time.time()-t; assert n == rows, n; say('snapshot over HTTP', f'{s:.1f} s, {rows/s:,.0f} rows/s'); say('memory so far, peak', f'{mem(a)} MB')
c0 = cpu(a); time.sleep(5); say('idle CPU', f'{(cpu(a)-c0)/5*100:.1f} % of one core')
class Tail(threading.Thread):
    def __init__(s): super().__init__(daemon=True); s.d = []; s.start()
    def run(s):
        ids = {}
        with urllib.request.urlopen(url+f'/v1/stream?slot=l&from={status()["journal"]["end"]}') as r:
            for l in r:
                now = time.time()*1000; m = json.loads(l)
                if m['k'] == 'table': ids[m['table']['id']] = m['table']['name']
                elif m['k'] == 'row' and ids.get(m['t']) == 'TICKS' and m['a']: s.d.append(now-m['a'][1])
q = Tail(); time.sleep(.3); java('latency', 1000); time.sleep(.5); d = sorted(q.d); assert len(d) == 1000, len(d); say('commit to HTTP consumer', f'median {d[500]:.0f} ms, 99% {d[990]:.0f} ms, max {d[-1]:.0f} ms')
def tps(): return int(java('update', 6000, 5, 4, 1))
off, on = [], []; tps(); r = None
for _ in range(3): on.append(tps()); a.kill(); a.wait(); off.append(tps()); a = agent(); ready(time.time())
say('Derby transactions/s (4 threads, 5 updates)', f'without agent {off}, with agent {on}')
a.kill(); a.wait(); time.sleep(.2); java('update', 100000, 5, 8, 1); t = time.time(); a = agent(); ready(t)
while status()['rows'] < 500000 and time.time()-t < 60: time.sleep(.02)
s = time.time()-t; assert status()['rows'] >= 500000, status(); say('after downtime with lost logs: compare, 1M rows', f'{s:.1f} s, {500000/s:,.0f} rows/s, {100000/s:,.0f} transactions/s'); say('memory, peak', f'{mem(a)} MB'); a.kill(); a.wait()
name = 'bench'; cs.setup(name); a = agent(cs.config(name)); ready(time.time()); t = time.time()
while open(w+'/agent.log').read().count('rows delivered') < 3 and time.time()-t < 100: time.sleep(.2)
for l in re.findall(r'sink:(\w+): snapshot of (\d+) rows delivered in ([\d.]+)s', open(w+'/agent.log').read()): say(f'initial copy to {l[0]}, all three at once', f'{l[2]} s, {int(l[1])/float(l[2]):,.0f} rows/s')
t = time.time(); java('update', 20000, 5, 8, 1); e = time.time();
while time.time()-e < 60:
    st = status()
    if len(st['consumers']) >= 3 and all((c if isinstance(c, int) else c.get('pos', 0)) >= st['journal']['end'] for n, c in st['consumers'].items() if n.startswith('sink:')): break
    time.sleep(.05)
say('100k live row updates to all three', f'Derby took {e-t:.1f} s, sinks done {time.time()-e:.1f} s later'); say('memory with three sinks, peak', f'{mem(a)} MB'); st = os.stat(os.environ['BIN']); say('binary', f'{st.st_size/1e6:.1f} MB')
