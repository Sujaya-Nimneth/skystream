// Package clickhouse builds native-protocol connections and applies the
// versioned schema used by the processor.
package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// Options is the subset of configuration needed to open a connection.
type Options struct {
	Addrs        []string
	Database     string
	Username     string
	Password     string
	DialTimeout  time.Duration
	MaxOpenConns int
}

func (o Options) validate() error {
	var errs []error
	if len(o.Addrs) == 0 {
		errs = append(errs, errors.New("addrs: at least one is required"))
	}
	if strings.TrimSpace(o.Database) == "" {
		errs = append(errs, errors.New("database: must not be empty"))
	}
	if strings.TrimSpace(o.Username) == "" {
		errs = append(errs, errors.New("username: must not be empty"))
	}
	return errors.Join(errs...)
}

// clientOptions converts Options into clickhouse-go settings. It does not open
// a socket.
func (o Options) clientOptions() (*clickhouse.Options, error) {
	if err := o.validate(); err != nil {
		return nil, err
	}
	return &clickhouse.Options{
		Addr: o.Addrs,
		Auth: clickhouse.Auth{
			Database: o.Database,
			Username: o.Username,
			Password: o.Password,
		},
		DialTimeout:  o.DialTimeout,
		MaxOpenConns: o.MaxOpenConns,
		Compression:  &clickhouse.Compression{Method: clickhouse.CompressionLZ4},
	}, nil
}

// Open creates a lazy connection pool. The first network round trip happens on
// Ping or the first query.
func Open(o Options) (clickhouse.Conn, error) {
	opts, err := o.clientOptions()
	if err != nil {
		return nil, fmt.Errorf("clickhouse options: %w", err)
	}
	conn, err := clickhouse.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("clickhouse open: %w", err)
	}
	return conn, nil
}

// Execer is the minimal connection surface needed to apply schema statements.
type Execer interface {
	Exec(ctx context.Context, query string, args ...any) error
}

// LoadDDL reads a schema file from disk.
func LoadDDL(path string) (string, error) {
	blob, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read schema %s: %w", path, err)
	}
	return string(blob), nil
}

// ApplySchema executes each statement in ddl in order. The splitter assumes
// semicolons only terminate statements, which holds for the shipped schema.
func ApplySchema(ctx context.Context, db Execer, ddl string) error {
	stmts, err := SplitStatements(ddl)
	if err != nil {
		return err
	}
	for i, stmt := range stmts {
		if err := db.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("apply schema statement %d: %w", i+1, err)
		}
	}
	return nil
}

// SplitStatements removes full-line comments and splits ddl on semicolons.
func SplitStatements(ddl string) ([]string, error) {
	var b strings.Builder
	for _, line := range strings.Split(ddl, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "--") {
			continue
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}

	var stmts []string
	for _, raw := range strings.Split(b.String(), ";") {
		if stmt := strings.TrimSpace(raw); stmt != "" {
			stmts = append(stmts, stmt)
		}
	}
	if len(stmts) == 0 {
		return nil, errors.New("schema: no statements found")
	}
	return stmts, nil
}
