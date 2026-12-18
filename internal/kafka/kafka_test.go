package kafka

import (
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func validOptions() Options {
	return Options{
		Brokers:        []string{"localhost:19092"},
		ClientID:       "skystream-test",
		ConsumerGroup:  "skystream-test",
		FetchMaxBytes:  1 << 20,
		SessionTimeout: 10 * time.Second,
	}
}

func TestProducerOptions(t *testing.T) {
	opts, err := ProducerOptions(validOptions())
	if err != nil {
		t.Fatalf("ProducerOptions: %v", err)
	}
	if len(opts) == 0 {
		t.Fatal("expected options")
	}
}

func TestConsumerOptions(t *testing.T) {
	opts, err := ConsumerOptions(validOptions())
	if err != nil {
		t.Fatalf("ConsumerOptions: %v", err)
	}
	if len(opts) == 0 {
		t.Fatal("expected options")
	}
}

func TestOptionsValidation(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*Options)
		want    string
		require func(Options) error
	}{
		{"producer no brokers", func(o *Options) { o.Brokers = nil }, "brokers", func(o Options) error { _, err := ProducerOptions(o); return err }},
		{"producer empty client", func(o *Options) { o.ClientID = " " }, "client_id", func(o Options) error { _, err := ProducerOptions(o); return err }},
		{"consumer no group", func(o *Options) { o.ConsumerGroup = "" }, "consumer_group", func(o Options) error { _, err := ConsumerOptions(o); return err }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := validOptions()
			tt.mutate(&o)
			err := tt.require(o)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want mention of %q", err, tt.want)
			}
		})
	}
}

func TestProducerAllowsEmptyGroup(t *testing.T) {
	o := validOptions()
	o.ConsumerGroup = ""
	if _, err := ProducerOptions(o); err != nil {
		t.Errorf("producer should not require a consumer group: %v", err)
	}
}

func TestSubscription(t *testing.T) {
	for _, topic := range []string{TopicRaw, "custom.raw"} {
		o := validOptions()
		o.RawTopic = topic
		opts, err := ConsumerOptions(o)
		if err != nil {
			t.Fatal(err)
		}
		c, err := kgo.NewClient(opts...)
		if err != nil {
			t.Fatal(err)
		}
		topics := c.GetConsumeTopics()
		c.Close()
		if len(topics) != 1 || topics[0] != topic {
			t.Fatal(topics)
		}
	}
}
