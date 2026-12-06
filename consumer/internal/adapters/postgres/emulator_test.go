package postgres

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/skolldire/go-engine/aws/queue"
	"github.com/skolldire/payout-router/consumer/internal/app"
)

func TestEmulatorInboxDeduplicationAndDLQ(t *testing.T) {
	endpoint := os.Getenv("PAYOUT_TEST_EMULATOR")
	if endpoint == "" {
		t.Skip("PAYOUT_TEST_EMULATOR is required")
	}
	s, db := integrationStore(t)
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
	if _, err := db.Exec(`INSERT INTO payouts(tenant,id,currency,amount,recipient,reference,state)
	 VALUES ('demo','sample','USD',30,'simulated','fixture','succeeded')`); err != nil {
		t.Fatal(err)
	}
	e := app.Event{Tenant: "demo", PayoutID: "sample", State: "succeeded", Version: 1}
	e.ID = app.Identity(e.Tenant, e.PayoutID, "payout.succeeded")
	body, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	first, err := q.Send(ctx, body, nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := q.Send(ctx, body, nil)
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("expected distinct broker message IDs")
	}
	poll, stopPoll := context.WithCancel(ctx)
	defer stopPoll()
	seen := make(chan string, 2)
	done := make(chan error, 1)
	opts := queue.DefaultConsumeOptions()
	opts.Poll = time.Second
	opts.Visibility = 2 * time.Second
	opts.BatchSize = 2
	opts.Workers = 2
	go func() {
		done <- queue.ConsumeJSON(poll, q, func(ctx context.Context, m queue.Message[app.Event]) error {
			if err := s.ApplyOnce(ctx, m.Body); err != nil {
				return err
			}
			seen <- m.ID
			return nil
		}, opts)
	}()
	ids := map[string]bool{}
	for len(ids) < 2 {
		select {
		case id := <-seen:
			ids[id] = true
		case err := <-done:
			t.Fatalf("consumer stopped: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if !ids[first] || !ids[second] {
		t.Fatalf("duplicate broker messages not consumed: %v", ids)
	}
	var inboxRows, effects int
	if err := db.QueryRow(`SELECT (SELECT count(*) FROM inbox),(SELECT count(*) FROM payout_projection)`).Scan(&inboxRows, &effects); err != nil || inboxRows != 1 || effects != 1 {
		t.Fatalf("inbox=%d effects=%d: %v", inboxRows, effects, err)
	}
	stopPoll()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	poison, err := raw.SendMessage(ctx, &awssqs.SendMessageInput{QueueUrl: aws.String(main), MessageBody: aws.String("poison")})
	if err != nil {
		t.Fatal(err)
	}
	for {
		dlq, err := raw.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{QueueUrl: aws.String(dead), MaxNumberOfMessages: 10})
		if err != nil {
			t.Fatal(err)
		}
		if len(dlq.Messages) > 0 {
			if aws.ToString(dlq.Messages[0].Body) != "poison" {
				t.Fatalf("unexpected DLQ body for message %s", aws.ToString(poison.MessageId))
			}
			break
		}
		receive, err := raw.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{QueueUrl: aws.String(main), MaxNumberOfMessages: 10, WaitTimeSeconds: 1})
		if err != nil {
			t.Fatal(err)
		}
		for _, msg := range receive.Messages {
			if aws.ToString(msg.Body) != "poison" {
				if _, err := raw.DeleteMessage(ctx, &awssqs.DeleteMessageInput{QueueUrl: aws.String(main), ReceiptHandle: msg.ReceiptHandle}); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if _, err := raw.ChangeMessageVisibility(ctx, &awssqs.ChangeMessageVisibilityInput{QueueUrl: aws.String(main), ReceiptHandle: msg.ReceiptHandle}); err != nil {
				t.Fatal(err)
			}
		}
	}
}
