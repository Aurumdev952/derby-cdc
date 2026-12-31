package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	feedEvery  = 5 * time.Second // ClickHouse prefers few large inserts
	feedRows   = 20000
	feedBytes  = 16 << 20
	statusFeed = time.Minute
)

// feeder copies history to ClickHouse. Postgres remembers what was sent; a batch sent twice is merged there by row id.
type feeder struct {
	db                        *pgxpool.Pool
	url, user, pass, database string
	http                      *http.Client
}

type version struct {
	ID         int64      `json:"id"`
	Site       string     `json:"site"`
	Table      string     `json:"tbl"`
	Key        string     `json:"key"`
	Op         string     `json:"op"`
	Data       string     `json:"data"`
	ChangedAt  *time.Time `json:"changed_at"`
	ReceivedAt time.Time  `json:"received_at"`
}

func newFeeder(db *pgxpool.Pool, u string) *feeder {
	name := os.Getenv("CLICKHOUSE_DATABASE")
	if name == "" {
		name = "pos"
	}
	return &feeder{db, u, os.Getenv("CLICKHOUSE_USER"), os.Getenv("CLICKHOUSE_PASSWORD"), name, &http.Client{Timeout: 2 * time.Minute}}
}

// run never gives up: while ClickHouse is away, rows wait in Postgres and the pharmacies notice nothing.
func (f *feeder) run(ctx context.Context) {
	wait, ready, told := feedEvery, false, time.Time{}
	for {
		err := error(nil)
		if !ready {
			if err = f.reconcile(ctx); err == nil {
				ready = true
				log.Print("clickhouse: connected")
			}
		}
		for n := feedRows; err == nil && n > 0; {
			n, err = f.feed(ctx)
		}
		if err == nil && time.Since(told) > statusFeed {
			if err = f.status(ctx); err == nil {
				told = time.Now()
			}
		}
		if err != nil {
			wait = min(wait*2, time.Minute)
			log.Printf("clickhouse: %v; trying again in %s", err, wait)
		} else {
			wait = feedEvery
		}
		time.Sleep(wait)
	}
}

func (f *feeder) feed(ctx context.Context) (int, error) {
	rows, err := f.db.Query(ctx, "select id,site,tbl,key,op,data::text,changed_at,received_at from history where not sent order by id limit $1", feedRows)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var ids []int64
	var b bytes.Buffer
	out := json.NewEncoder(&b)
	for b.Len() < feedBytes && rows.Next() {
		var v version
		if err := rows.Scan(&v.ID, &v.Site, &v.Table, &v.Key, &v.Op, &v.Data, &v.ChangedAt, &v.ReceivedAt); err != nil {
			return 0, err
		}
		ids = append(ids, v.ID)
		if err := out.Encode(v); err != nil {
			return 0, err
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(ids) == 0 {
		return 0, err
	}
	if err := f.insert(ctx, "history", &b); err != nil {
		return 0, err
	}
	_, err = f.db.Exec(ctx, "update history set sent=true where id=any($1)", ids)
	return len(ids), err
}

func (f *feeder) status(ctx context.Context) error {
	rows, err := f.db.Query(ctx, "select row_to_json(x)::text from (select id,name,status,seen_at,rows,missing_columns,skipped_tables,coalesce(refused,'') refused,now() at from site_status) x")
	if err != nil {
		return err
	}
	all, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(all) == 0 {
		return err
	}
	return f.insert(ctx, "site_log", strings.NewReader(strings.Join(all, "\n")))
}

// reconcile runs before the first copy. If Postgres was restored from a backup, ClickHouse holds versions Postgres does
// not know, and their ids are about to be given out again. Ids then continue after the highest one, and every row
// concerned is sent again as Postgres has it.
func (f *feeder) reconcile(ctx context.Context) error {
	return pgx.BeginFunc(ctx, f.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "lock table history in exclusive mode"); err != nil { // no ids are given out meanwhile
			return err
		}
		var known int64
		if err := tx.QueryRow(ctx, "select coalesce(max(id),0) from history where sent").Scan(&known); err != nil {
			return err
		}
		r, err := f.query(ctx, "select toString(id), site, tbl, key, data from {db}.history where id > "+fmt.Sprint(known)+" order by id format JSONCompactEachRow", nil)
		if err != nil {
			return err
		}
		defer r.Close()
		if _, err := tx.Exec(ctx, "create temp table ahead(id bigint, site text, tbl text, key text, data jsonb) on commit drop"); err != nil {
			return err
		}
		d := json.NewDecoder(bufio.NewReader(r))
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"ahead"}, []string{"id", "site", "tbl", "key", "data"}, pgx.CopyFromFunc(func() ([]any, error) {
			var v [5]string
			if err := d.Decode(&v); err == io.EOF {
				return nil, nil
			} else if err != nil {
				return nil, err
			}
			var id int64
			_, err := fmt.Sscan(v[0], &id)
			return []any{id, v[1], v[2], v[3], v[4]}, err
		}))
		if err != nil {
			return err
		}
		// A batch that arrived just before the gateway stopped is also ahead, but Postgres has the same rows.
		var unknown bool
		if err := tx.QueryRow(ctx, "select exists(select 1 from ahead a where not exists(select 1 from history h where h.id=a.id and h.site=a.site and h.tbl=a.tbl and h.key=a.key and h.data=a.data))").Scan(&unknown); err != nil || !unknown {
			return err
		}
		if _, err := tx.Exec(ctx, "select setval('history_id_seq', greatest((select max(id) from ahead), (select last_value from history_id_seq)))"); err != nil {
			return err
		}
		t, err := tx.Exec(ctx, `insert into history(site,tbl,key,op,data,changed_at)
			select k.site, k.tbl, k.key, case when c.key is null then 'd' else 'u' end, coalesce(c.data, k.data), c.changed_at
			from (select distinct on (site,tbl,key) * from (select id,site,tbl,key,data from ahead union all select id,site,tbl,key,data from history where not sent) x order by site,tbl,key,id desc) k
			join site s on s.id=k.site left join current_row c on c.site=k.site and c.tbl=k.tbl and c.key=k.key`)
		log.Printf("clickhouse: it is ahead of this database, which was restored from a backup; sending %d rows again", t.RowsAffected())
		return err
	})
}

func (f *feeder) insert(ctx context.Context, table string, rows io.Reader) error {
	r, err := f.query(ctx, "insert into {db}."+table+" format JSONEachRow", rows)
	if err == nil {
		err = r.Close()
	}
	return err
}

func (f *feeder) query(ctx context.Context, sql string, body io.Reader) (io.ReadCloser, error) {
	q := url.Values{"query": {strings.ReplaceAll(sql, "{db}", f.database)}, "date_time_input_format": {"best_effort"}, "wait_end_of_query": {"1"}}
	req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(f.url, "/")+"/?"+q.Encode(), body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-ClickHouse-User", f.user)
	req.Header.Set("X-ClickHouse-Key", f.pass)
	r, err := f.http.Do(req)
	if e := (*url.Error)(nil); errors.As(err, &e) {
		return nil, e.Err // without the address, which holds the whole query
	} else if err != nil {
		return nil, err
	}
	if r.StatusCode != 200 {
		defer r.Body.Close()
		m, _ := io.ReadAll(io.LimitReader(r.Body, 400))
		return nil, errors.New(strings.TrimSpace(string(m)))
	}
	return r.Body, nil
}
