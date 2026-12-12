package clickhouse

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func validOptions() Options {
	return Options{
		Addrs:        []string{"localhost:9000"},
		Database:     "skystream",
		Username:     "default",
		DialTimeout:  2 * time.Second,
		MaxOpenConns: 4,
	}
}

func TestClientOptions(t *testing.T) {
	opts, err := validOptions().clientOptions()
	if err != nil {
		t.Fatalf("clientOptions: %v", err)
	}
	if len(opts.Addr) != 1 || opts.Addr[0] != "localhost:9000" {
		t.Errorf("addr = %v", opts.Addr)
	}
	if opts.Auth.Database != "skystream" || opts.Auth.Username != "default" {
		t.Errorf("auth = %+v", opts.Auth)
	}
	if opts.DialTimeout != 2*time.Second || opts.MaxOpenConns != 4 {
		t.Errorf("timeouts/pool = %v/%d", opts.DialTimeout, opts.MaxOpenConns)
	}
}

func TestClientOptionsValidation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Options)
		want   string
	}{
		{"no addrs", func(o *Options) { o.Addrs = nil }, "addrs"},
		{"no database", func(o *Options) { o.Database = "" }, "database"},
		{"no username", func(o *Options) { o.Username = " " }, "username"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := validOptions()
			tt.mutate(&o)
			_, err := o.clientOptions()
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want mention of %q", err, tt.want)
			}
		})
	}
}

func TestSplitStatements(t *testing.T) {
	ddl := `-- header comment
CREATE DATABASE IF NOT EXISTS skystream;
-- another comment
CREATE TABLE IF NOT EXISTS skystream.t (id UInt64)
ENGINE = MergeTree
ORDER BY id;

`
	stmts, err := SplitStatements(ddl)
	if err != nil {
		t.Fatalf("SplitStatements: %v", err)
	}
	if len(stmts) != 2 {
		t.Fatalf("got %d statements, want 2: %#v", len(stmts), stmts)
	}
	if strings.Contains(stmts[0], "--") || !strings.HasPrefix(stmts[0], "CREATE DATABASE") {
		t.Errorf("first statement = %q", stmts[0])
	}
	if !strings.Contains(stmts[1], "ORDER BY id") {
		t.Errorf("second statement = %q", stmts[1])
	}
}

func TestSplitStatementsEmpty(t *testing.T) {
	if _, err := SplitStatements("-- only a comment\n"); err == nil {
		t.Fatal("expected error for comment-only schema")
	}
}

type fakeExecer struct {
	queries []string
	failAt  int
}

func (f *fakeExecer) Exec(_ context.Context, query string, _ ...any) error {
	f.queries = append(f.queries, query)
	if f.failAt > 0 && len(f.queries) == f.failAt {
		return errors.New("boom")
	}
	return nil
}

func TestApplySchema(t *testing.T) {
	fake := &fakeExecer{}
	if err := ApplySchema(context.Background(), fake, "CREATE TABLE a; CREATE TABLE b;"); err != nil {
		t.Fatalf("ApplySchema: %v", err)
	}
	if len(fake.queries) != 2 {
		t.Fatalf("executed %d statements, want 2", len(fake.queries))
	}
}

func TestApplySchemaError(t *testing.T) {
	fake := &fakeExecer{failAt: 2}
	err := ApplySchema(context.Background(), fake, "CREATE TABLE a; CREATE TABLE b;")
	if err == nil || !strings.Contains(err.Error(), "statement 2") {
		t.Fatalf("error = %v, want statement 2 failure", err)
	}
}
