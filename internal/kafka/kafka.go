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
	Brokers               []string
	ClientID              string
	ConsumerGroup         string
	RawTopic              string
	FetchMaxBytes         int32
	SessionTimeout        time.Duration
	Compression           string
	ProducerBatchMaxBytes int32
	ProducerLinger        time.Duration
	MaxBufferedRecords    int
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
//
// Franz-go enables idempotent writes by default; combined with AllISRAcks this
// gives exactly-once-per-partition sequencing at the broker without retry
// duplicates. Keyed records use the sticky key partitioner, so every update for
// one aircraft hashes to the same partition.
func ProducerOptions(o Options) ([]kgo.Opt, error) {
	if err := o.validate(false); err != nil {
		return nil, fmt.Errorf("producer options: %w", err)
	}
	codec, err := compressionCodec(o.Compression)
	if err != nil {
		return nil, err
	}
	batchMax := o.ProducerBatchMaxBytes
	if batchMax == 0 {
		batchMax = 1 << 20
	}
	linger := o.ProducerLinger
	if linger == 0 {
		linger = time.Millisecond
	}
	buffered := o.MaxBufferedRecords
	if buffered == 0 {
		buffered = 10_000
	}
	if batchMax < 0 {
		return nil, errors.New("producer options: batch_max_bytes must not be negative")
	}
	if linger < 0 {
		return nil, errors.New("producer options: linger must not be negative")
	}
	if buffered < 0 {
		return nil, errors.New("producer options: max_buffered_records must not be negative")
	}
	return []kgo.Opt{
		kgo.SeedBrokers(o.Brokers...),
		kgo.ClientID(o.ClientID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ProducerBatchCompression(codec),
		kgo.ProducerLinger(linger),
		kgo.MaxBufferedRecords(buffered),
		kgo.ProducerBatchMaxBytes(batchMax),
	}, nil
}

func compressionCodec(name string) (kgo.CompressionCodec, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "zstd":
		return kgo.ZstdCompression(), nil
	case "none":
		return kgo.NoCompression(), nil
	case "gzip":
		return kgo.GzipCompression(), nil
	case "snappy":
		return kgo.SnappyCompression(), nil
	case "lz4":
		return kgo.Lz4Compression(), nil
	default:
		return kgo.CompressionCodec{}, fmt.Errorf("producer options: unknown compression %q", name)
	}
}

// ConsumerOptions builds options for a cooperative-sticky consumer with
// automatic commits disabled. The processor commits offsets manually after the
// ClickHouse batch is acknowledged.
func ConsumerOptions(o Options) ([]kgo.Opt, error) {
	if err := o.validate(true); err != nil {
		return nil, fmt.Errorf("consumer options: %w", err)
	}
	if o.RawTopic == "" {
		o.RawTopic = TopicRaw
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(o.Brokers...),
		kgo.ClientID(o.ClientID),
		kgo.ConsumerGroup(o.ConsumerGroup),
		kgo.ConsumeTopics(o.RawTopic),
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
