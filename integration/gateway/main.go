// The central end: receives agreed columns from many sites over HTTPS and keeps them in Postgres.
// Each request is one database transaction that also moves the site's position, so a repeated request changes nothing.
package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

const (
	maxCompressed = 64 << 20
	maxPlain      = 512 << 20
	batchRows     = 1000
)

type site struct {
	id       string
	pos      *int64
	snapshot int64
	contract list // what the site sends
	approved list // what any site may send
}

type line struct {
	Table string          `json:"table"`
	Shape string          `json:"shape"`
	Issue *string         `json:"problem"`
	T     string          `json:"t"`
	Op    string          `json:"op"`
	Ts    int64           `json:"ts"`
	Key   json.RawMessage `json:"k"`
	Row   json.RawMessage `json:"r"`
}

type refusal struct {
	code int
	msg  string
}

func (r refusal) Error() string { return r.msg }
func refuse(code int, f string, a ...any) error {
	return refusal{code, fmt.Sprintf(f, a...)}
}

func main() {
	ctx := context.Background()
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	for i := 0; ; i++ {
		if _, err = db.Exec(ctx, schema); err == nil {
			break
		}
		if i == 30 {
			log.Fatal(err)
		}
		time.Sleep(time.Second)
	}
	switch a := os.Args[1:]; {
	case len(a) == 3 && a[0] == "enrol":
		enrol(ctx, db, a[1], a[2])
	case len(a) == 1 && a[0] == "approve":
		list, err := readList(os.Stdin)
		if err == nil {
			err = approve(ctx, db, list)
		}
		if err != nil {
			log.Fatal(err)
		}
	case len(a) == 0:
		if u := os.Getenv("CLICKHOUSE_URL"); u != "" {
			go newFeeder(db, u).run(ctx)
		}
		serve(db)
	default:
		log.Fatal("usage: gateway                      serve\n       gateway enrol <id> <name>    add a site, or replace its token; prints the token once\n       gateway approve < <file>     replace the approved list of columns with this warehouse-tables.properties")
	}
}

func enrol(ctx context.Context, db *pgxpool.Pool, id, name string) {
	b := make([]byte, 24)
	rand.Read(b)
	token := hex.EncodeToString(b)
	h := sha256.Sum256([]byte(token))
	if _, err := db.Exec(ctx, "insert into site(id,name,token_hash) values($1,$2,$3) on conflict(id) do update set name=$2, token_hash=$3, instance=null, pos=null", id, name, h[:]); err != nil {
		log.Fatal(err)
	}
	fmt.Println(token)
}

func serve(db *pgxpool.Pool) {
	m := http.NewServeMux()
	route := func(pattern string, f func(context.Context, pgx.Tx, *site, *http.Request) (any, error)) {
		m.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			var out any
			err := pgx.BeginFunc(r.Context(), db, func(tx pgx.Tx) error {
				s, err := authenticate(r.Context(), tx, r)
				if err == nil {
					out, err = f(r.Context(), tx, s, r)
				}
				return err
			})
			var no refusal
			if errors.As(err, &no) {
				if no.code == http.StatusForbidden { // the refused request left no trace, so note it here
					if _, err := db.Exec(r.Context(), "update site set refused=$2, seen_at=now() where token_hash=$1", tokenHash(r), no.msg); err != nil {
						log.Print(err)
					}
				}
				http.Error(w, no.msg, no.code)
			} else if err != nil {
				log.Printf("%s: %v", r.URL.Path, err)
				http.Error(w, "internal error", 500)
			} else {
				json.NewEncoder(w).Encode(out)
			}
		})
	}
	route("GET /v1/position", position)
	route("POST /v1/reset", func(ctx context.Context, tx pgx.Tx, s *site, _ *http.Request) (any, error) {
		_, err := tx.Exec(ctx, "update site set pos=null where id=$1", s.id)
		return nil, err
	})
	route("POST /v1/snapshot/begin", begin)
	route("POST /v1/snapshot/rows", func(ctx context.Context, tx pgx.Tx, s *site, r *http.Request) (any, error) {
		if err := s.copying(r); err != nil {
			return nil, err
		}
		return nil, store(ctx, tx, s, r)
	})
	route("POST /v1/snapshot/end", end)
	route("POST /v1/changes", changes)
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ping(r.Context()); err != nil {
			http.Error(w, "database unavailable", 503)
		}
	})
	srv := &http.Server{Addr: ":8443", Handler: m, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 2 * time.Minute, IdleTimeout: 2 * time.Minute}
	log.Printf("listening on %s", srv.Addr)
	if c := os.Getenv("TLS_CERT"); c != "" {
		log.Fatal(srv.ListenAndServeTLS(c, os.Getenv("TLS_KEY")))
	}
	log.Fatal(srv.ListenAndServe()) // behind a proxy that ends TLS
}

func tokenHash(r *http.Request) []byte {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	h := sha256.Sum256([]byte(token))
	return h[:]
}

// authenticate also locks the site's row, so one site's requests are handled one at a time.
func authenticate(ctx context.Context, tx pgx.Tx, r *http.Request) (*site, error) {
	var s site
	var contract []byte
	var instance *string
	var recent *bool
	err := tx.QueryRow(ctx, "select id,pos,snapshot,contract,instance,seen_at > now()-interval '5 minutes' from site where token_hash=$1 for update", tokenHash(r)).Scan(&s.id, &s.pos, &s.snapshot, &contract, &instance, &recent)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, refuse(401, "unknown site token")
	} else if err != nil {
		return nil, err
	}
	if contract != nil {
		if err := json.Unmarshal(contract, &s.contract); err != nil {
			return nil, err
		}
	}
	if s.approved, err = approved(ctx, tx); err != nil {
		return nil, err
	}
	me := r.Header.Get("X-Instance")
	if instance == nil || *instance != me {
		if instance != nil && recent != nil && *recent {
			return nil, refuse(409, "another computer is sending with this token; stop it, or wait 5 minutes after it stopped")
		}
		// Positions belong to one computer's journal, so a new computer starts with a full copy.
		s.pos = nil
	}
	_, err = tx.Exec(ctx, "update site set seen_at=now(), instance=$2, pos=$3 where id=$1", s.id, me, s.pos)
	return &s, err
}

func position(ctx context.Context, tx pgx.Tx, s *site, _ *http.Request) (any, error) {
	if s.approved.permits(s.contract) != nil {
		s.pos = nil // the site then proposes its list again, and is told what is wrong with it
	} else if _, err := tx.Exec(ctx, "update site set refused=null where id=$1 and refused is not null", s.id); err != nil {
		return nil, err
	}
	shapes := map[string]string{}
	rows, err := tx.Query(ctx, "select tbl, shape from site_table where site=$1", s.id)
	if err != nil {
		return nil, err
	}
	var t, sh string
	_, err = pgx.ForEachRow(rows, []any{&t, &sh}, func() error { shapes[t] = sh; return nil })
	return map[string]any{"pos": s.pos, "contract": s.contract, "shapes": shapes}, err
}

func (s *site) copying(r *http.Request) error {
	if r.URL.Query().Get("id") != fmt.Sprint(s.snapshot) || s.pos != nil {
		return refuse(409, "this copy was replaced by a newer one")
	}
	return nil
}

func begin(ctx context.Context, tx pgx.Tx, s *site, r *http.Request) (any, error) {
	b, err := io.ReadAll(body(r))
	var c list
	if err != nil || json.Unmarshal(b, &c) != nil {
		return nil, refuse(400, "the list of agreed columns is not valid")
	}
	if err := s.approved.permits(c); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "delete from site_table where site=$1", s.id); err != nil {
		return nil, err
	}
	_, err = tx.Exec(ctx, "update site set pos=null, snapshot=snapshot+1, contract=$2, refused=null where id=$1", s.id, b)
	return s.snapshot + 1, err
}

func end(ctx context.Context, tx pgx.Tx, s *site, r *http.Request) (any, error) {
	var pos int64
	if _, err := fmt.Sscan(r.URL.Query().Get("pos"), &pos); err != nil {
		return nil, refuse(400, "pos is missing")
	}
	if s.pos != nil && *s.pos == pos {
		return pos, nil // repeated: our first answer was lost
	}
	if err := s.copying(r); err != nil {
		return nil, err
	}
	// Rows the new copy did not contain were deleted while we were not told.
	_, err := tx.Exec(ctx, "with gone as (delete from current_row where site=$1 and snapshot<>$2 returning *) insert into history(site,tbl,key,op,data) select site,tbl,key,'d',data from gone", s.id, s.snapshot)
	if err == nil {
		_, err = tx.Exec(ctx, "update site set pos=$2, copied_at=now() where id=$1", s.id, pos)
	}
	return pos, err
}

func changes(ctx context.Context, tx pgx.Tx, s *site, r *http.Request) (any, error) {
	var from, pos int64
	if _, err := fmt.Sscan(r.URL.Query().Get("from")+" "+r.URL.Query().Get("pos"), &from, &pos); err != nil {
		return nil, refuse(400, "from or pos is missing")
	}
	if s.pos != nil && *s.pos == pos {
		return pos, nil // repeated: our first answer was lost
	}
	if s.pos == nil || *s.pos != from {
		return nil, refuse(409, "these changes do not continue from the last ones received")
	}
	if err := store(ctx, tx, s, r); err != nil {
		return nil, err
	}
	_, err := tx.Exec(ctx, "update site set pos=$2 where id=$1", s.id, pos)
	return pos, err
}

type failed struct{ error }

func (f failed) Read([]byte) (int, error) { return 0, f.error }

func body(r *http.Request) io.Reader {
	z, err := gzip.NewReader(io.LimitReader(r.Body, maxCompressed))
	if err != nil {
		return failed{refuse(400, "the body is not gzip")}
	}
	return io.LimitReader(z, maxPlain)
}

func store(ctx context.Context, tx pgx.Tx, s *site, r *http.Request) error {
	if err := s.approved.permits(s.contract); err != nil {
		return err
	}
	check := s.contract.checker()
	d := json.NewDecoder(bufio.NewReaderSize(body(r), 1<<16))
	b := &pgx.Batch{}
	flush := func() error {
		err := tx.SendBatch(ctx, b).Close()
		b = &pgx.Batch{}
		return err
	}
	for {
		var l line
		if err := d.Decode(&l); err == io.EOF {
			return flush()
		} else if err != nil {
			return refuse(400, "unreadable line: %v", err)
		}
		if err := check(&l); err != nil {
			return err
		}
		if l.Table != "" {
			b.Queue("insert into site_table(site,tbl,shape,problem) values($1,$2,$3,$4) on conflict(site,tbl) do update set shape=$3, problem=$4, changed_at=now()", s.id, l.Table, l.Shape, l.Issue)
		} else {
			var at *time.Time
			if l.Ts > 0 {
				t := time.UnixMilli(l.Ts)
				at = &t
			}
			b.Queue("select put_row($1,$2,$3,$4,$5,$6,$7)", s.id, l.T, string(l.Key), l.Op, []byte(l.Row), at, s.snapshot)
		}
		if b.Len() >= batchRows {
			if err := flush(); err != nil {
				return err
			}
		}
	}
}
