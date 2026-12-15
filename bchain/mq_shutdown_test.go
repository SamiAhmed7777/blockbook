//go:build unittest

package bchain

import (
	"context"
	"testing"
	"time"
)

func TestMQConcurrentShutdown(t *testing.T) {
	mq, err := NewMQ("inproc://idle", nil, func(NotificationType) {}, SubscriptionTopics{
		BlockSubscribe: "hashblock", BlockReceive: "hashblock",
		TxSubscribe: "hashtx", TxReceive: "hashtx",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan error, 8)
	for i := 0; i < cap(results); i++ {
		go func() { results <- mq.Shutdown(ctx) }()
	}
	for i := 0; i < cap(results); i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if err := mq.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
