package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/skolldire/go-engine/aws/queue"
	outboxpostgres "github.com/skolldire/go-engine/outbox/postgres"
	sqsevents "github.com/skolldire/payout-router/relay/internal/adapters/sqs"
)

func TestEmulatorOutboxLostAckRepublishes(t *testing.T) {
	endpoint := os.Getenv("PAYOUT_TEST_EMULATOR")
	if endpoint == "" {
		t.Skip("PAYOUT_TEST_EMULATOR is required")
	}
	pool, db := integrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	session, err := LoadLocal(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	raw := awssqs.NewFromConfig(session.Raw())
	name := "payout-test-" + rand.Text()
	main, dead, err := LocalQueues(ctx, raw, name, "2")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		for _, url := range []string{main, dead} {
			if _, err := raw.DeleteQueue(cleanup, &awssqs.DeleteQueueInput{QueueUrl: aws.String(url)}); err != nil {
				t.Error(err)
			}
		}
	})
	qcfg := queue.DefaultConfig()
	qcfg.Name = name
	q, err := queue.New(session, qcfg, queue.Dependencies{})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"id":"sample","tenant":"demo","payout_id":"sample","state":"succeeded","version":1}`)
	if _, err := db.Exec(`INSERT INTO outbox(event_id,topic,event_key,content_type,sequence_num,body,headers,available_us)
	 VALUES ($1,$2,$3,$4,1,$5,$6,0)`, []byte("sample"), []byte("payout.succeeded"), []byte("sample"), []byte("application/json"), body, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	cfg := outboxpostgres.DefaultStoreConfig()
	cfg.LeaseDuration = time.Minute
	o, err := outboxpostgres.NewStore(pool, cfg)
	if err != nil {
		t.Fatal(err)
	}
	delivery, err := o.Claim(ctx, 1)
	if err != nil || len(delivery) != 1 {
		t.Fatalf("claim %+v: %v", delivery, err)
	}
	brokerID, err := q.Send(ctx, delivery[0].Event.Body, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Model the ACK write failing after SQS accepted the message.
	if _, err := db.Exec(`UPDATE outbox SET lease_until_us=0`); err != nil {
		t.Fatal(err)
	}
	relayCtx, stopRelay := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- sqsevents.Relay(relayCtx, pool, q) }()
	defer stopRelay()
	for {
		var state string
		if err := db.QueryRowContext(ctx, `SELECT state FROM outbox`).Scan(&state); err != nil {
			t.Fatal(err)
		}
		if state == "acked" {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("relay stopped: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	stopRelay()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for len(ids) < 2 {
		response, err := raw.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{
			QueueUrl: aws.String(main), MaxNumberOfMessages: 10, WaitTimeSeconds: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, message := range response.Messages {
			if aws.ToString(message.Body) != string(body) {
				t.Fatal("relay changed the event body")
			}
			ids[aws.ToString(message.MessageId)] = true
			if _, err := raw.DeleteMessage(ctx, &awssqs.DeleteMessageInput{QueueUrl: aws.String(main), ReceiptHandle: message.ReceiptHandle}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !ids[brokerID] {
		t.Fatal("missing original broker message")
	}
}
