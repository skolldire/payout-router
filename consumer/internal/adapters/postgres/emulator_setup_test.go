package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/url"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/skolldire/go-engine/aws/core"
)

func LoadLocal(ctx context.Context, endpoint string) (*core.Session, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" {
		return nil, errors.New("expected an HTTPS emulator endpoint")
	}
	ip := net.ParseIP(u.Hostname())
	if ip == nil || !ip.IsLoopback() {
		return nil, errors.New("emulator endpoint must use a loopback IP")
	}
	cfg := core.DefaultConfig()
	cfg.Region = "us-east-1"
	cfg.Endpoint = endpoint
	return core.Load(ctx, cfg)
}

func LocalQueues(ctx context.Context, client *awssqs.Client, name string, visibility string) (string, string, error) {
	dlq, err := client.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String(name + "-dlq")})
	if err != nil {
		return "", "", err
	}
	attrs, err := client.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{QueueUrl: dlq.QueueUrl,
		AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameQueueArn}})
	if err != nil {
		return "", "", err
	}
	arn := attrs.Attributes[string(types.QueueAttributeNameQueueArn)]
	if arn == "" {
		return "", "", errors.New("missing dead-letter queue ARN")
	}
	redrive, err := json.Marshal(struct {
		Target string `json:"deadLetterTargetArn"`
		Count  int    `json:"maxReceiveCount"`
	}{arn, 2})
	if err != nil {
		return "", "", err
	}
	main, err := client.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String(name), Attributes: map[string]string{
		string(types.QueueAttributeNameRedrivePolicy):     string(redrive),
		string(types.QueueAttributeNameVisibilityTimeout): visibility,
	}})
	if err != nil {
		return "", "", err
	}
	return aws.ToString(main.QueueUrl), aws.ToString(dlq.QueueUrl), nil
}
