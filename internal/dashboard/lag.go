package dashboard

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// KafkaLag reads consumer-group lag through the Kafka protocol.
type KafkaLag struct {
	admin *kadm.Client
	group string
	topic string
	now   func() time.Time
}

// NewKafkaLag builds a lag provider for one group and topic.
func NewKafkaLag(admin *kadm.Client, group, topic string) *KafkaLag {
	return &KafkaLag{admin: admin, group: group, topic: topic, now: time.Now}
}

// GroupLag returns per-partition lag and the total.
func (k *KafkaLag) GroupLag(ctx context.Context) (LagSummary, error) {
	described, err := k.admin.Lag(ctx, k.group)
	if err != nil {
		return LagSummary{}, fmt.Errorf("kafka lag: %w", err)
	}

	summary := LagSummary{Group: k.group, UpdatedAt: k.now()}
	group, ok := described[k.group]
	if !ok {
		return summary, fmt.Errorf("group %q unavailable", k.group)
	}
	if group.DescribeErr != nil {
		return summary, fmt.Errorf("kafka describe group: %w", group.DescribeErr)
	}
	if group.FetchErr != nil {
		return summary, fmt.Errorf("kafka fetch offsets: %w", group.FetchErr)
	}

	for _, partition := range group.Lag.Sorted() {
		if k.topic != "" && partition.Topic != k.topic {
			continue
		}
		lag := partition.Lag
		if lag < 0 || partition.Err != nil {
			return summary, fmt.Errorf("lag unavailable for partition %d", partition.Partition)
		}
		summary.TotalLag += lag
		summary.Partitions = append(summary.Partitions, PartitionLag{
			Topic:         partition.Topic,
			Partition:     partition.Partition,
			CurrentOffset: partition.Commit.At,
			EndOffset:     partition.End.Offset,
			Lag:           lag,
		})
	}
	if len(summary.Partitions) == 0 {
		return summary, fmt.Errorf("no assigned partitions for %s", k.topic)
	}
	return summary, nil
}
