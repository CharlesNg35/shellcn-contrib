package sqldb

import (
	"strings"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

var brackets = Quoted{
	Quote:     func(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" },
	Forbidden: "\x00[]:",
}

func TestQuotedConstraint(t *testing.T) {
	cases := []struct {
		name    string
		kind    string
		columns any
		check   string
		ref     string
		refcols string
		want    string
	}{
		{name: "pk_app", kind: "PRIMARY KEY", columns: []any{"id"}, want: "CONSTRAINT [pk_app] PRIMARY KEY ([id])"},
		{name: "uq_email", kind: "UNIQUE", columns: "email", want: "CONSTRAINT [uq_email] UNIQUE ([email])"},
		{name: "uq_pair", kind: "unique", columns: []any{"a", "b"}, want: "CONSTRAINT [uq_pair] UNIQUE ([a], [b])"},
		{name: "ck_age", kind: "CHECK", check: "[age] >= 0", want: "CONSTRAINT [ck_age] CHECK ([age] >= 0)"},
		{name: "fk_person", kind: "FOREIGN KEY", columns: "person_id", ref: "dbo.people", refcols: "id", want: "CONSTRAINT [fk_person] FOREIGN KEY ([person_id]) REFERENCES [dbo].[people] ([id])"},
	}
	for _, tc := range cases {
		got, err := brackets.Constraint(Constraint{Name: tc.name, Type: tc.kind, Columns: tc.columns, Check: tc.check, RefTable: tc.ref, RefColumns: tc.refcols})
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q want %q", tc.name, got, tc.want)
		}
	}
}

func TestQuotedConstraintRejectsUnsafe(t *testing.T) {
	if _, err := brackets.Constraint(Constraint{Name: "ck", Type: "CHECK", Columns: nil, Check: "1=1; DROP TABLE x", RefTable: "", RefColumns: ""}); err == nil {
		t.Fatal("unsafe check expression accepted")
	}
	if _, err := brackets.Constraint(Constraint{Name: "pk", Type: "PRIMARY KEY", Columns: nil, Check: "", RefTable: "", RefColumns: ""}); err == nil {
		t.Fatal("primary key without columns accepted")
	}
	if _, err := brackets.Constraint(Constraint{Name: "fk", Type: "FOREIGN KEY", Columns: "a", Check: "", RefTable: "bad.ref.table", RefColumns: "id"}); err == nil {
		t.Fatal("over-qualified referenced table accepted")
	}
	if _, err := brackets.Constraint(Constraint{Name: "bad:name", Type: "UNIQUE", Columns: "a", Check: "", RefTable: "", RefColumns: ""}); err == nil {
		t.Fatal("invalid constraint identifier accepted")
	}
	if _, err := brackets.Constraint(Constraint{Name: "c", Type: "GIBBERISH", Columns: "a", Check: "", RefTable: "", RefColumns: ""}); err == nil {
		t.Fatal("unknown constraint type accepted")
	}
}

func TestQuotedTable(t *testing.T) {
	if got, err := brackets.Table("people"); err != nil || got != "[people]" {
		t.Fatalf("bare table: got %q err=%v", got, err)
	}
	if got, err := brackets.Table("dbo.people"); err != nil || got != "[dbo].[people]" {
		t.Fatalf("qualified table: got %q err=%v", got, err)
	}
	if _, err := brackets.Table(""); err == nil {
		t.Fatal("empty referenced table accepted")
	}
}

func TestQuotedSingle(t *testing.T) {
	if got, err := brackets.Single("name"); err != nil || got != "name" {
		t.Fatalf("string ident: got %q err=%v", got, err)
	}
	if got, err := brackets.Single([]any{"name"}); err != nil || got != "name" {
		t.Fatalf("array ident: got %q err=%v", got, err)
	}
	if _, err := brackets.Single([]any{"a", "b"}); err == nil {
		t.Fatal("multi-element array accepted")
	}
	if _, err := brackets.Single("bad:name"); err == nil {
		t.Fatal("invalid identifier accepted")
	}
}

func TestQuotedIdent(t *testing.T) {
	if got, err := brackets.Ident(" a b "); err != nil || got != "a b" {
		t.Fatalf("Ident = %q, %v", got, err)
	}
	if _, err := brackets.Ident(""); err == nil {
		t.Fatal("empty identifier accepted")
	}
	if got, err := brackets.Optional("  "); err != nil || got != "" {
		t.Fatalf("Optional = %q, %v", got, err)
	}
	if _, err := brackets.Optional("a]"); err == nil {
		t.Fatal("forbidden character accepted")
	}
}

func TestIndexStatement(t *testing.T) {
	got, err := IndexStatement(brackets.Quote, "[ix]", "[t]", []any{"a", "b"}, true)
	if err != nil || got != "CREATE UNIQUE INDEX [ix] ON [t] ([a], [b])" {
		t.Fatalf("IndexStatement = %q, %v", got, err)
	}
	if _, err := IndexStatement(brackets.Quote, "[ix]", "[t]", "", false); err == nil {
		t.Fatal("index without columns accepted")
	}
}

func TestBoolish(t *testing.T) {
	for _, v := range []any{true, int64(1), 1, "1", "yes", "TRUE"} {
		if !Boolish(v) {
			t.Fatalf("Boolish(%#v) = false", v)
		}
	}
	for _, v := range []any{false, int64(0), "no", nil, 1.0} {
		if Boolish(v) {
			t.Fatalf("Boolish(%#v) = true", v)
		}
	}
}

func TestCompletions(t *testing.T) {
	c := NewCompletions("SELECT", "SELECT")
	c.Add(CompletionItem{Label: "t", Type: "table", Detail: "s"}, CompletionItem{Label: "t", Type: "table", Detail: "s"}, CompletionItem{Label: "t", Type: "table", Detail: "o"})
	if got := c.Items(); len(got) != 3 || got[0].Type != "keyword" {
		t.Fatalf("Items = %+v", got)
	}
}

func TestGraphFromRows(t *testing.T) {
	g := GraphFromRows(
		[]plugin.TableRow{{"table_schema": "s", "table_name": "a", "column_name": "id", "data_type": "int"}},
		[]plugin.TableRow{{"constraint_name": "fk", "child_schema": "s", "child_table": "a", "child_column": "id", "parent_schema": "s", "parent_table": "b", "parent_column": "id"}},
		true,
	)
	if !g.Truncated || len(g.Nodes) != 2 || len(g.Edges) != 1 {
		t.Fatalf("GraphFromRows = %+v", g)
	}
}

func TestQuotedColumn(t *testing.T) {
	got, err := brackets.Column(ColumnSpec{Name: "n", Type: "int", Nullable: true, Default: "0", Unique: true}, true)
	if err != nil || got != "[n] int NULL DEFAULT 0 UNIQUE" {
		t.Fatalf("Column = %q, %v", got, err)
	}
	got, err = brackets.Column(ColumnSpec{Name: "id", Type: "int", Nullable: true, Primary: true}, false)
	if err != nil || got != "[id] int NOT NULL PRIMARY KEY" {
		t.Fatalf("Column = %q, %v", got, err)
	}
	if _, err := brackets.Column(ColumnSpec{Name: "n", Type: "int; drop"}, false); err == nil {
		t.Fatal("unsafe type accepted")
	}
}
