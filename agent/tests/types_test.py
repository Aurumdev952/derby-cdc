"""types_test.py <workdir> <classpath> <port> [java] [url attributes]: all types, snapshot then live changes, then a restart."""
import sys, subprocess, os, time, json, shutil
sys.path.insert(0, os.path.dirname(__file__)); from lib import *
w, cp, port = os.path.abspath(sys.argv[1]), sys.argv[2], sys.argv[3]; java = (sys.argv[4] if len(sys.argv) > 4 and sys.argv[4] else 'java').split(); attr = sys.argv[5:6]
bin_ = os.environ.get('BIN', os.path.join(os.path.dirname(os.path.abspath(__file__)), '../target/release/derbycdc'))
shutil.rmtree(w, ignore_errors=True); os.makedirs(w); os.chdir(w)
db = subprocess.Popen(java+['-cp', cp, 'TypesDb', w+'/db']+attr, stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding='utf-8')
while True:
    l = db.stdout.readline()
    if not l: sys.exit('derby died')
    if l.startswith('READY'): ver = l.split()[1]; break
    print('  derby:', l.strip())
def cmd(c):
    db.stdin.write(c+'\n'); db.stdin.flush(); r = db.stdout.readline().strip()
    if r != 'OK': print('  FAIL', c, r)
    return r
SINKS = os.environ.get('SINKS'); SINKS = SINKS and f'{SINKS}{int(time.time())}'
if SINKS: import check_sinks as cs; cs.setup(SINKS)
open('c.toml', 'w').write(f'[derby]\npath="{w}/db"\nstate_dir="{w}/state"\n[server]\nlisten="127.0.0.1:{port}"\n'+(cs.config(SINKS) if SINKS else ''))
import atexit
def agent():
    p = subprocess.Popen([bin_, 'run', 'c.toml'], stderr=open('agent.log', 'a')); atexit.register(p.kill); return p
def wait():
    for _ in range(100):
        try: http(f'http://127.0.0.1:{port}/health'); return
        except Exception: time.sleep(.1)
    sys.exit('agent not ready: '+open('agent.log').read()[-500:])
def catch_up(rep, q=''):
    with http(f'http://127.0.0.1:{port}/v1/stream?slot=t&follow=false{q}') as r:
        for l in r: rep.line(json.loads(l))
    http(f'http://127.0.0.1:{port}/v1/ack?slot=t&pos={rep.pos}', 'POST')
ok = True
def check(what, rep):
    global ok; cmd(f'dump {w}/dump.json'); truth = load('dump.json'); bad = rep.compare(truth)+(cs.wait('dump.json', port, SINKS, secs=20) if SINKS else []); ok &= not bad
    print(f'{"PASS" if not bad else "FAIL"} {ver} {what}: {len(truth)} tables, {sum(map(len, truth.values()))} rows, ops {rep.ops}'); [print("   ", b[:400]) for b in bad[:4]]
a = agent(); wait(); SINKS and cs.connect(SINKS, port); rep = Replica(); catch_up(rep); check('snapshot', rep)
cmd('mutate'); time.sleep(.6); catch_up(rep); check('live changes', rep)
a.kill(); a.wait(); cmd('mutate2') if False else cmd("update t_varchar set v='while agent was down' where id=1"); [cmd('call syscs_util.syscs_checkpoint_database()') for _ in range(3)]
a = agent(); wait(); time.sleep(.6); catch_up(rep); check('changes made while agent was killed', rep)
fresh = Replica(); catch_up(fresh, '&snapshot=always'); check('new snapshot after restart', fresh)
a.kill(); db.stdin.write('quit\n'); db.stdin.close(); db.wait(); print('RESULT', 'PASS' if ok else 'FAIL', ver); sys.exit(not ok)
