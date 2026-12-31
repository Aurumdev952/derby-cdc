package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// list maps "SCHEMA.TABLE" to columns, written NAME, or hash(NAME) for a code in place of the value.
type list map[string][]string

// A table without a primary key is identified by where Derby keeps the row.
const rowID = "_DERBY_ROWID"

var code = regexp.MustCompile(`^(null|"[0-9a-f]{32}")$`)

func bare(col string) (name string, hashed bool) {
	if n, ok := strings.CutPrefix(col, "hash("); ok {
		return strings.TrimSuffix(n, ")"), true
	}
	return col, false
}

// permits tells whether everything in c is approved. An approved column may also be sent as a code.
func (approved list) permits(c list) error {
	if len(approved) == 0 {
		return refuse(403, "no list of columns is approved yet")
	}
	for t, cols := range c {
		for _, col := range cols {
			if name, _ := bare(col); !slices.Contains(approved[t], col) && !slices.Contains(approved[t], name) {
				return refuse(403, "%s.%s is not on the approved list", t, col)
			}
		}
	}
	return nil
}

// checker compares what arrives with what the site said it would send, so a faulty agent cannot send more.
func (c list) checker() func(*line) error {
	cols := map[string]map[string]bool{}
	for t, cs := range c {
		cols[t] = map[string]bool{rowID: false}
		for _, col := range cs {
			name, hashed := bare(col)
			cols[t][name] = hashed
		}
	}
	return func(l *line) error {
		t := l.Table + l.T // a line has one of them
		have, ok := cols[t]
		if !ok {
			return refuse(403, "table %s was not announced", t)
		}
		if l.Row == nil {
			return nil
		}
		var row map[string]json.RawMessage
		if err := json.Unmarshal(l.Row, &row); err != nil {
			return refuse(400, "unreadable row of %s", t)
		}
		sent := map[string]bool{}
		for name, v := range row {
			hashed, ok := have[name]
			if !ok {
				return refuse(403, "%s.%s was sent but not announced", t, name)
			}
			if hashed && !code.Match(v) {
				return refuse(403, "%s.%s should be a code", t, name)
			}
			sent[string(v)] = true
		}
		var key []json.RawMessage
		if err := json.Unmarshal(l.Key, &key); err != nil {
			return refuse(400, "unreadable key of %s", t)
		}
		for _, k := range key {
			if !sent[string(k)] {
				return refuse(403, "the key of %s holds something that is not in its row", t)
			}
		}
		return nil
	}
}

func approved(ctx context.Context, tx pgx.Tx) (list, error) {
	rows, err := tx.Query(ctx, "select tbl, columns from approved")
	if err != nil {
		return nil, err
	}
	l, t, c := list{}, "", []string(nil)
	_, err = pgx.ForEachRow(rows, []any{&t, &c}, func() error { l[t] = slices.Clone(c); return nil })
	return l, err
}

// readList reads the file the application ships, warehouse-tables.properties.
func readList(r io.Reader) (list, error) {
	l, s := list{}, bufio.NewScanner(r)
	for n := 1; s.Scan(); n++ {
		text := strings.TrimSpace(strings.TrimPrefix(s.Text(), "\ufeff"))
		if text == "" || text[0] == '#' || text[0] == '!' {
			continue
		}
		t, cols, ok := strings.Cut(text, "=")
		t = strings.TrimSpace(t)
		if !ok || strings.Contains(text, `\`) || strings.Count(t, ".") != 1 || l[t] != nil {
			return nil, fmt.Errorf("line %d: expected SCHEMA.TABLE = COLUMN, COLUMN on one line, once for each table", n)
		}
		for _, c := range strings.Split(cols, ",") {
			c = strings.TrimSpace(c)
			if name, hashed := bare(c); name == "" || strings.ContainsAny(name, "() ") || hashed != strings.HasSuffix(c, ")") {
				return nil, fmt.Errorf("line %d: %q is not a column", n, c)
			}
			l[t] = append(l[t], c)
		}
	}
	if len(l) == 0 && s.Err() == nil {
		return nil, fmt.Errorf("the list is empty")
	}
	return l, s.Err()
}

func approve(ctx context.Context, db *pgxpool.Pool, l list) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		old, err := approved(ctx, tx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "delete from approved"); err != nil {
			return err
		}
		for t, c := range l {
			if _, err := tx.Exec(ctx, "insert into approved(tbl,columns) values($1,$2)", t, c); err != nil {
				return err
			}
		}
		report := func(sign string, a, b list) {
			for t, cols := range a {
				for _, c := range cols {
					if !slices.Contains(b[t], c) {
						fmt.Println(sign, t+"."+c)
					}
				}
			}
		}
		report("+", l, old)
		report("-", old, l)
		fmt.Printf("%d tables approved\n", len(l))
		return nil
	})
}
