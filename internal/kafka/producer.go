package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Producer publishes keyed records to one topic and tracks the first delivery
// error so Flush can surface it.
type Producer struct {
	client *kgo.Client
	topic  string

	mu       sync.Mutex
	firstErr error
}

// NewProducer builds a producer. No broker connection is made until the first
// record is published.
func NewProducer(topic string, o Options) (*Producer, error) {
	if strings.TrimSpace(topic) == "" {
		return nil, errors.New("producer: topic must not be empty")
	}
	opts, err := ProducerOptions(o)
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("producer: new client: %w", err)
	}
	return &Producer{client: client, topic: topic}, nil
}

// Publish enqueues one record keyed by key. The key must be the aircraft
// icao24 so all updates for an aircraft stay ordered on one partition.
// Publish is asynchronous; delivery errors surface from Flush or Shutdown.
func (p *Producer) Publish(ctx context.Context, key string, value []byte) error {
	return p.PublishTo(ctx, p.topic, key, value)
}

// PublishTo enqueues one record on an explicit topic. The processor uses it to
// route schema-drift and DLQ records through a single producer.
func (p *Producer) PublishTo(ctx context.Context, topic, key string, value []byte) error {
	if strings.TrimSpace(topic) == "" {
		return errors.New("producer: topic must not be empty")
	}
	if strings.TrimSpace(key) == "" {
		return errors.New("producer: partition key must not be empty")
	}
	if len(value) == 0 {
		return errors.New("producer: value must not be empty")
	}
	p.client.Produce(ctx, &kgo.Record{
		Topic: topic,
		Key:   []byte(key),
		Value: value,
	}, func(_ *kgo.Record, err error) {
		if err != nil {
			p.setError(err)
		}
	})
	return nil
}

// Flush waits for all buffered records to be acknowledged and returns the first
// delivery error observed.
func (p *Producer) Flush(ctx context.Context) error {
	if err := p.client.Flush(ctx); err != nil {
		return fmt.Errorf("producer: flush: %w", err)
	}
	return p.firstError()
}

// Shutdown flushes buffered records and closes the client. Call it from a
// SIGINT/SIGTERM handler so in-flight records are not dropped.
func (p *Producer) Shutdown(ctx context.Context) error {
	flushErr := p.Flush(ctx)
	p.client.Close()
	return flushErr
}

func (p *Producer) setError(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.firstErr == nil {
		p.firstErr = err
	}
}

func (p *Producer) firstError() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.firstErr
}
