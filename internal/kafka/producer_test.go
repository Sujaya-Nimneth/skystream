package kafka

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestNewProducerValidation(t *testing.T) {
	tests := []struct {
		name  string
		topic string
		opts  Options
		want  string
	}{
		{"empty topic", " ", validOptions(), "topic"},
		{"no brokers", "telemetry.raw", Options{ClientID: "x"}, "brokers"},
		{"bad compression", "telemetry.raw", withCompression(validOptions(), "brotli"), "compression"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := NewProducer(tt.topic, tt.opts)
			if err == nil {
				p.client.Close()
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not mention %q", err, tt.want)
			}
		})
	}
}

func withCompression(o Options, name string) Options {
	o.Compression = name
	return o
}

func TestProducerOptionsRejectsNegatives(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Options)
		want   string
	}{
		{"negative batch", func(o *Options) { o.ProducerBatchMaxBytes = -1 }, "batch_max_bytes"},
		{"negative linger", func(o *Options) { o.ProducerLinger = -time.Millisecond }, "linger"},
		{"negative buffered", func(o *Options) { o.MaxBufferedRecords = -1 }, "max_buffered_records"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := validOptions()
			tt.mutate(&o)
			_, err := ProducerOptions(o)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want mention of %q", err, tt.want)
			}
		})
	}
}

func TestPublishRejectsEmptyKeyAndValue(t *testing.T) {
	p, err := NewProducer(TopicRaw, validOptions())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.client.Close()

	ctx := context.Background()
	if err := p.Publish(ctx, "", []byte(`{}`)); err == nil {
		t.Error("expected empty key error")
	}
	if err := p.Publish(ctx, "a1b2c3", nil); err == nil {
		t.Error("expected empty value error")
	}
}

func TestProducerShutdownWithoutRecords(t *testing.T) {
	p, err := NewProducer(TopicRaw, validOptions())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func TestPublishToValidatesTopic(t *testing.T) {
	p, err := NewProducer(TopicRaw, validOptions())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.client.Close()

	if err := p.PublishTo(context.Background(), "", "a1b2c3", []byte(`{}`)); err == nil {
		t.Error("expected empty topic error")
	}
}
