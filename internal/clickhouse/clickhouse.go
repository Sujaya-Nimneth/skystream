// Package clickhouse builds native-protocol connections for the processor and
// dashboard.
package clickhouse

import (
	"errors"
	"fmt"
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
