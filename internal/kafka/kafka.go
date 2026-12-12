// Package kafka centralizes topic names and franz-go client options so the
// ingestor and processor share one connection policy.
package kafka

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Topic names used across the pipeline.
const (
	TopicRaw         = "telemetry.raw"
	TopicSchemaDrift = "telemetry.schema_drift"
	TopicDLQ         = "telemetry.dlq"
)

// Options is the subset of configuration needed to build clients.
type Options struct {
	Brokers        []string
	ClientID       string
	ConsumerGroup  string
	FetchMaxBytes  int32
	SessionTimeout time.Duration
}

func (o Options) validate(requireGroup bool) error {
	var errs []error
	if len(o.Brokers) == 0 {
		errs = append(errs, errors.New("brokers: at least one is required"))
	}
	for _, b := range o.Brokers {
		if strings.TrimSpace(b) == "" {
			errs = append(errs, errors.New("brokers: empty entry"))
		}
	}
	if strings.TrimSpace(o.ClientID) == "" {
		errs = append(errs, errors.New("client_id: must not be empty"))
	}
	if requireGroup && strings.TrimSpace(o.ConsumerGroup) == "" {
		errs = append(errs, errors.New("consumer_group: must not be empty"))
	}
	return errors.Join(errs...)
}

// ProducerOptions builds options for an idempotent, all-ISR producer. The
// ingestor uses these to publish envelopes to telemetry.raw.
func ProducerOptions(o Options) ([]kgo.Opt, error) {
	if err := o.validate(false); err != nil {
		return nil, fmt.Errorf("producer options: %w", err)
	}
	return []kgo.Opt{
		kgo.SeedBrokers(o.Brokers...),
		kgo.ClientID(o.ClientID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.MaxBufferedRecords(10_000),
		kgo.ProducerBatchMaxBytes(1 << 20),
	}, nil
}

// ConsumerOptions builds options for a cooperative-sticky consumer with
// automatic commits disabled. The processor commits offsets manually after the
// ClickHouse batch is acknowledged.
func ConsumerOptions(o Options) ([]kgo.Opt, error) {
	if err := o.validate(true); err != nil {
		return nil, fmt.Errorf("consumer options: %w", err)
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(o.Brokers...),
		kgo.ClientID(o.ClientID),
		kgo.ConsumerGroup(o.ConsumerGroup),
		kgo.ConsumeTopics(TopicRaw),
		kgo.DisableAutoCommit(),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
	}
	if o.FetchMaxBytes > 0 {
		opts = append(opts, kgo.FetchMaxBytes(o.FetchMaxBytes))
	}
	if o.SessionTimeout > 0 {
		opts = append(opts, kgo.SessionTimeout(o.SessionTimeout))
	}
	return opts, nil
}
