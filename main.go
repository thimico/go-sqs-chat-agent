package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

func main() {
	cfg := loadConfig()

	awsCfg, err := config.LoadDefaultConfig(context.TODO(), config.WithRegion(cfg.AWSRegion))
	if err != nil {
		log.Fatalf("unable to load SDK config: %v", err)
	}

	client := sqs.NewFromConfig(awsCfg)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	processQueue(ctx, client, cfg)
}

func processQueue(ctx context.Context, client *sqs.Client, cfg Config) {
	sem := make(chan struct{}, cfg.MaxConcurrent)
	var wg sync.WaitGroup
	backoff := time.Second

	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		default:
		}

		result, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            aws.String(cfg.SQSQueueURL),
			MaxNumberOfMessages: cfg.MaxMessages,
			// WaitTimeSeconds=20 enables long-polling: API holds connection up to 20 s
			// waiting for messages, eliminating empty polls and reducing API cost ~95%.
			WaitTimeSeconds: cfg.WaitTimeSeconds,
			// VisibilityTimeout must exceed worst-case handleMessage duration; otherwise
			// the same message is redelivered to another worker before processing ends.
			VisibilityTimeout: cfg.VisibilityTimeout,
		})
		if err != nil {
			if ctx.Err() != nil {
				wg.Wait()
				return
			}
			log.Printf("failed to receive messages: %v", err)
			time.Sleep(backoff)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second

		for _, msg := range result.Messages {
			msg := msg
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				processMessage(ctx, client, cfg.SQSQueueURL, msg)
			}()
		}
	}
}

// processMessage deletes the SQS message only on successful handling.
// On failure, the message stays visible after VisibilityTimeout expires,
// allowing the DLQ policy to take over after maxReceiveCount retries.
func processMessage(ctx context.Context, client *sqs.Client, queueURL string, msg sqstypes.Message) {
	if err := handleMessage(aws.ToString(msg.Body)); err != nil {
		log.Printf("error handling message %s: %v", aws.ToString(msg.MessageId), err)
		return
	}

	_, err := client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueURL),
		ReceiptHandle: msg.ReceiptHandle,
	})
	if err != nil {
		log.Printf("failed to delete message %s: %v", aws.ToString(msg.MessageId), err)
	}
}

func handleMessage(body string) error {
	// processa evento de sessão encerrada
	// chamada a banco de dados, enriquecimento e logging
	_ = body
	return nil
}
