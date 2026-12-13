package cql

import (
	"strconv"
	"testing"
)

func TestScanPagesWalksPagesForTheGridSearchTerm(t *testing.T) {
	const token = "_token"
	pages := [][]row{
		{{"name": "alpha", token: int64(11)}, {"name": "beta", token: int64(12)}},
		{{"name": "gamma", token: int64(21)}, {"name": "delta", token: int64(22)}},
		{{"name": "match-me", token: int64(31)}, {"name": "epsilon", token: int64(32)}},
	}
	fetch := func(state []byte) ([]row, []byte, error) {
		at, _ := strconv.Atoi(string(state))
		var next []byte
		if at+1 < len(pages) {
			next = []byte(strconv.Itoa(at + 1))
		}
		return pages[at], next, nil
	}

	rows, next, err := ScanPages(fetch, nil, "", 2, 100, token)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(rows) != 2 || string(next) != "1" {
		t.Fatalf("an unfiltered scan must read one page: %#v cursor=%q", rows, next)
	}

	rows, next, err = ScanPages(fetch, nil, "match-me", 2, 100, token)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(rows) != 1 || rows[0]["name"] != "match-me" || len(next) != 0 {
		t.Fatalf("the term must be honored across pages and end without a cursor: %#v cursor=%q", rows, next)
	}

	rows, next, err = ScanPages(fetch, nil, "match-me", 2, 3, token)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(rows) != 0 || string(next) != "2" {
		t.Fatalf("the budget must stop the walk and resume from a cursor: %#v cursor=%q", rows, next)
	}

	rows, _, err = ScanPages(fetch, nil, "1", 2, 100, token)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("a hidden column must not match the term: %#v", rows)
	}
}
