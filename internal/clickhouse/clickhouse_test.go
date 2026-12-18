package clickhouse

import (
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
