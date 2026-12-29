"""check_sinks.py <dump.json> <agent port> <name>: compare Postgres, ClickHouse and Kafka contents with Derby's own dump, value by value."""
import sys, os, json, subprocess, time, base64, urllib.request, urllib.parse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); from lib import *
PG = lambda db, q: subprocess.run(['docker', 'exec', '-i', 'derbycdc-t-pg', 'psql', '-U', 'postgres', '-At', '-d', db], input=q, capture_output=True, encoding='utf-8')
def CH(q):
    for i in range(20):
        try: return CH1(q)
        except (ConnectionError, urllib.error.URLError) as e:
            if isinstance(e, urllib.error.HTTPError) or i == 19: raise
            time.sleep(.5)
def CH1(q): return urllib.request.urlopen(urllib.request.Request('http://127.0.0.1:55482/?output_format_json_quote_64bit_integers=0&output_format_json_quote_decimals=1', q.encode(), {'X-ClickHouse-User': 'default', 'X-ClickHouse-Key': 'cdc'})).read().decode()
def config(name): return '' if ALL == ('connect',) else f'''
[[sink]]
type="postgres"
url="postgres://postgres:cdc@127.0.0.1:55481/{name}"
[[sink]]
type="clickhouse"
url="http://127.0.0.1:55482"
password="cdc"
database="{name}"
[[sink]]
type="kafka"
brokers=["127.0.0.1:55484"]
topic_prefix="{name}"
max_message_bytes=20000000
'''
ALL = tuple(os.environ.get('ONLY', 'pg,ch,kafka').split(',')); REST = 'http://127.0.0.1:18083/connectors'
def connect(name, port):
    "Create the Debezium connector, once the agent answers. Call it after starting the agent."
    if 'connect' not in ALL: return
    cfg = {'connector.class': 'io.debezium.connector.derby.DerbyConnector', 'topic.prefix': 'dbz'+name, 'derby.agent.url': f'http://127.0.0.1:{port}', 'heartbeat.interval.ms': '1000', 'topic.creation.default.replication.factor': '1', 'topic.creation.default.partitions': '1', 'errors.retry.delay.initial.ms': '300', 'errors.retry.delay.max.ms': '1000', 'producer.override.max.request.size': '20000000'}
    cfg.update(json.loads(os.environ.get('CONNECT', '{}'))); last = None
    for _ in range(120):
        try: urllib.request.urlopen(urllib.request.Request(f'{REST}/{name}/config', json.dumps(cfg).encode(), {'Content-Type': 'application/json'}, method='PUT'), timeout=30).read(); return
        except urllib.error.HTTPError as e: last = e.read()[:600]
        except Exception as e: last = e
        time.sleep(.5)
    raise SystemExit(f'connector not created: {last}')
def undbz(v, c):
    "Debezium's default encodings back to the agent's text forms."
    import decimal, datetime
    if v is None: return None
    ty = c['type']
    if ty == 'decimal': return f"{decimal.Decimal(int.from_bytes(base64.b64decode(v), 'big', signed=True)).scaleb(-c['scale'], decimal.Context(prec=60)):.{c['scale']}f}"
    if ty == 'date': return str(datetime.date(1970, 1, 1)+datetime.timedelta(days=v))
    if ty == 'time': v //= 1000; return f'{v//3600:02}:{v//60%60:02}:{v%60:02}'
    if ty == 'timestamp': return (datetime.datetime(1970, 1, 1)+datetime.timedelta(microseconds=v)).strftime('%Y-%m-%d %H:%M:%S.%f').rjust(26, '0')
    return v
def setup(name):
    if 'connect' in ALL:
        try: http(f'{REST}/{name}', 'DELETE')
        except urllib.error.HTTPError: pass
        subprocess.run(['docker', 'exec', 'derbycdc-t-kafka', '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'localhost:9092', '--delete', '--if-exists', '--topic', 'dbz'+name+'\\..*'], capture_output=True)
    if ALL == ('connect',): return
    subprocess.run(['docker', 'exec', 'derbycdc-t-kafka', '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'localhost:9092', '--delete', '--if-exists', '--topic', name+'\\..*'], capture_output=True); PG('postgres', f'drop database if exists {name} with (force);'); PG('postgres', f'create database {name};'); CH(f'drop database if exists {name}')
B = {'char', 'varchar', 'long_varchar', 'clob', 'xml'}; Y = {'binary', 'varbinary', 'long_varbinary', 'blob', 'udt'}
def expect(v, ty, sink):
    if v is None: return None
    if ty in B and sink == 'pg': return v.replace('\0', '')
    if ty == 'timestamp' and sink != 'kafka': v = v[:26]
    if sink == 'ch' and ty in ('date', 'timestamp'):
        lo, hi = ('1900-01-01', '2299-12-31') if ty == 'date' else ('1900-01-01 00:00:00.000000', '2299-12-31 23:59:59.999999'); v = min(max(v, lo), hi)
    return v
def pg_rows(db, t):
    q = '"'; nm = (t['name'] if t['schema'] == 'APP' else t['schema']+'_'+t['name']).lower().replace(q, q*2); ex = []
    for c in t['columns']:
        n = q+c['name'].lower().replace(q, q*2)+q; ty = c['type']
        ex.append(f"replace(encode({n},'base64'),E'\\n','')" if ty in Y else f"to_char({n},'YYYY-MM-DD HH24:MI:SS.US')" if ty == 'timestamp' else f'{n}::text' if ty in ('decimal', 'date', 'time', 'xml') else n)
    r = PG(db, 'set timezone=utc;\\o\nselect json_build_array('.replace('\\o\n', '')+','.join(ex[:90])+')'+''.join(f'::jsonb||json_build_array({",".join(ex[i:i+90])})::jsonb' for i in range(90, len(ex), 90))+f' from public."{nm}";')
    if r.stderr: return r.stderr[:300]
    return [json.loads(l) for l in r.stdout.split('\n') if l.startswith('[')]
def ch_rows(db, t):
    e = lambda s: '`'+s.lower().replace('`', '\\`')+'`'; nm = t['name'] if t['schema'] == 'APP' else t['schema']+'_'+t['name']
    ex = [f"base64Encode({e(c['name'])})" if c['type'] in Y else f"toString({e(c['name'])})" if c['type'] in ('date', 'timestamp') else e(c['name']) for c in t['columns']]
    try: r = [json.loads(l) for l in CH(f"select {','.join(ex)} from {db}.{e(nm)} final format JSONCompactEachRow").split('\n') if l]
    except urllib.error.HTTPError as x: return x.read().decode()[:300]
    for row in r:
        for i, c in enumerate(t['columns']):
            if c['type'] == 'decimal' and row[i] is not None: row[i] = f"{__import__('decimal').Decimal(row[i]):.{c['scale']}f}"
    return r
def kafka_all(name):
    r = subprocess.run(['docker', 'exec', 'derbycdc-t-kafka', '/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', 'localhost:9092', '--include', name+'\\..*', '--from-beginning', '--timeout-ms', '4000', '--property', 'print.key=true', '--property', 'print.timestamp=true', '--property', 'null.literal=null'], capture_output=True, encoding='utf-8')
    d = {}
    for l in r.stdout.split('\n'):
        if '\t' not in l: continue
        ts, k, v = l.split('\t', 2); v = json.loads(v)
        if int(ts.split(':')[1]) < (time.time()-86400)*1000: raise SystemExit(f'Kafka record with an old timestamp ({ts}): retention would delete it')
        if v is None or 'source' not in v: continue
        t = d.setdefault(v['source']['schema']+'.'+v['source']['table'], {})
        if v['after'] is None: t.pop(k, None)
        else: t[k] = v['after']
    return d
def compare(dump, port, name, only=ALL):
    truth = load(dump); tables = json.load(http(f'http://127.0.0.1:{port}/v1/tables')); bad = []; kafka = kafka_all(name) if 'kafka' in only else kafka_all('dbz'+name) if 'connect' in only else {}
    for t in tables:
        n = t['schema']+'.'+t['name']; ty = [c['type'] for c in t['columns']]; cut = -1 if t['row_id'] else None
        for sink in only:
            got = [[x.get(c['name']) for c in t['columns']] for x in kafka.get(n, {}).values()] if sink in ('kafka', 'connect') else {'pg': pg_rows, 'ch': ch_rows}[sink](name, t)
            if sink == 'connect': got = [[undbz(x.get(c['name']), c) for c in t['columns']] for x in kafka.get(n, {}).values()]
            if isinstance(got, str): bad.append(f'{sink} {n}: {got}'); continue
            key = lambda r: json.dumps(r, sort_keys=True); a = sorted(key([expect(v, y, sink) for v, y in zip(r, ty)]) for r in truth.get(n, [])); b = sorted(key([float(v) if y in ('real', 'double') and v is not None else v for v, y in zip(r, ty)][:cut]) for r in got)
            if a != b and not (sink in ('kafka', 'connect') and os.environ.get('SINKS', '').startswith('ddl') and t['name'][:3] in ('EVO', 'JUN', 'BUL')): d = [(p[:150], q[:150]) for p, q in zip(a, b) if p != q][:1]; bad.append(f'{sink} {n}: derby {len(a)}, {sink} {len(b)} {d}')
    return bad
def wait(dump, port, name, only=ALL, secs=25):
    from concurrent.futures import ThreadPoolExecutor
    def one(s):
        end = time.time()+secs
        while (bad := compare(dump, port, name, (s,))) and time.time() < end:
            if s == 'connect' and (t := json.load(http(f'{REST}/{name}/status'))['tasks']) and t[0]['state'] == 'FAILED': return ['connector failed: '+t[0]['trace'][:1500]]
            time.sleep(1)
        return bad
    with ThreadPoolExecutor() as e: return sum(e.map(one, only), [])
if __name__ == '__main__':
    b = wait(sys.argv[1], sys.argv[2], sys.argv[3], secs=1); print('\n'.join(b) or 'MATCH'); sys.exit(bool(b))
