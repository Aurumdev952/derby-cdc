package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestReadList(t *testing.T) {
	l, err := readList(strings.NewReader("# agreed\n\nAPP.SALE = ID, hash(KEY_INVOICE) ,TOTAL\nAPP.PRODUCT=ID\n"))
	if err != nil || len(l) != 2 || strings.Join(l["APP.SALE"], "|") != "ID|hash(KEY_INVOICE)|TOTAL" {
		t.Fatal(l, err)
	}
	for _, bad := range []string{"", "SALE = ID", "APP.SALE", "APP.SALE = ID,,X", "APP.SALE = hash(ID", "APP.SALE = ID)", "APP.SALE = ID \\", "APP.A = X\nAPP.A = Y"} {
		if l, err := readList(strings.NewReader(bad)); err == nil {
			t.Errorf("%q was accepted as %v", bad, l)
		}
	}
}

func TestPermits(t *testing.T) {
	approved := list{"APP.SALE": {"ID", "hash(KEY_INVOICE)"}}
	for _, c := range []struct {
		send list
		ok   bool
	}{
		{list{"APP.SALE": {"ID"}}, true},
		{list{"APP.SALE": {"hash(ID)", "hash(KEY_INVOICE)"}}, true},
		{list{"APP.SALE": {"KEY_INVOICE"}}, false}, // approved only as a code
		{list{"APP.SALE": {"CLIENT"}}, false},
		{list{"APP.CLIENT": {"ID"}}, false},
	} {
		if err := approved.permits(c.send); (err == nil) != c.ok {
			t.Errorf("%v: %v", c.send, err)
		}
	}
	if (list{}).permits(list{}) == nil {
		t.Error("an empty approval must refuse everyone")
	}
}

func TestChecker(t *testing.T) {
	check := list{"APP.SALE": {"ID", "hash(KEY_INVOICE)"}}.checker()
	for row, ok := range map[string]bool{
		`{"ID":1,"KEY_INVOICE":"00112233445566778899aabbccddeeff"}`: true,
		`{"ID":1,"KEY_INVOICE":null}`:                               true,
		`{"ID":1,"KEY_INVOICE":"INV-77"}`:                           false,
		`{"ID":1,"CLIENT":"x"}`:                                     false,
	} {
		if err := check(&line{T: "APP.SALE", Key: json.RawMessage("[1]"), Row: json.RawMessage(row)}); (err == nil) != ok {
			t.Errorf("%s: %v", row, err)
		}
	}
	if check(&line{T: "APP.SALE", Key: json.RawMessage(`["Jane"]`), Row: json.RawMessage(`{"ID":1}`)}) == nil {
		t.Error("a key that is not in the row was accepted")
	}
	if check(&line{T: "APP.CLIENT"}) == nil {
		t.Error("an unannounced table was accepted")
	}
}
