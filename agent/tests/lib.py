"""Shared helpers: replay an agent stream and compare it with what Derby itself reports."""
import json, urllib.request
def norm(v): return v
def load(path):
    "Dump.java output -> {table: [row]}"
    t = {}
    for l in open(path, encoding='utf-8', errors='surrogatepass'):
        n, r = json.loads(l); t.setdefault(n, [])
        if r is not None: t[n].append(r)
    return t
class Replica:
    "Applies stream lines; strict: an update or delete whose before image is not what we hold is an error."
    def __init__(s): s.cur = {}; s.defs, s.rows, s.n, s.pos, s.errors, s.ops = {}, {}, 0, 0, [], {}
    def line(s, m):
        k = m['k']
        if k == 'table':
            t = m['table']; name = t['schema']+'.'+t['name']; old = s.cur.get(name); s.defs[t['id']] = s.cur[name] = t; rows = s.rows.get(name, {})
            if old and old['id'] != t['id']: rows = s.migrate(old, t, rows)
            s.rows[name] = rows
        elif k == 'drop': n = m['table']['schema']+'.'+m['table']['name']; s.rows.pop(n, None); s.cur.pop(n, None)
        elif k == 'row':
            t = s.defs[m['t']]; name = t['schema']+'.'+t['name']; rows = s.rows[name]; key = lambda r: json.dumps([r[i] for i in t['key']])
            s.ops[m['op']] = s.ops.get(m['op'], 0)+1; s.n += 1
            b, a, op = m['b'], m['a'], m['op']
            if b is not None:
                old = rows.pop(key(b), None)
                if old != b and len(s.errors) < 5: s.errors.append((name, op, str(old)[:200], str(b)[:200]))
            if a is not None:
                if key(a) in rows and len(s.errors) < 5: s.errors.append((name, op, 'row already present', key(a)))
                rows[key(a)] = a
        elif k in ('commit', 'snapshot_end', 'idle'): s.pos = m['pos']
        elif k == 'error': s.errors.append(m)
        return k
    def migrate(s, old, t, rows):
        "Same column matching rule as schema.rs `mapping`."
        o, n = old['columns'], t['columns']; names = [c['name'] for c in o]; new = [c['name'] for c in n]; m = []
        for i, c in enumerate(n):
            j = names.index(c['name']) if c['name'] in names else i if len(o) == len(n) and names[i] not in new else None
            m.append(j if j is not None and o[j]['type'] == c['type'] else None)
        if t['row_id'] != old['row_id'] or [m[k] for k in t['key']] != old['key']:
            if rows: s.errors.append((t['name'], 'key changed with rows left', len(rows)))
            return {}
        return {json.dumps([r[i] for i in t['key']]): r for r in ([None if j is None else r[j] for j in m] for r in rows.values())}
    def compare(s, truth):
        bad = [f'stream error {e}' for e in s.errors]
        for n in sorted(set(truth)|set(s.rows)):
            t = s.cur.get(n)
            cut = t and t['row_id']
            canon = lambda rs: sorted(json.dumps(r) for r in rs)
            x, y = canon(truth.get(n, [])), canon([r[:-1] if cut else r for r in s.rows.get(n, {}).values()])
            if n in truth and not t: bad.append(f'{n}: never sent'); continue
            if x != y:
                d = [(p[:160], q[:160]) for p, q in zip(x, y) if p != q][:2]; bad.append(f'{n}: derby {len(x)} rows, replica {len(y)}; e.g. {d or "count"}')
        return bad
def http(url, method='GET'): return urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=60)
