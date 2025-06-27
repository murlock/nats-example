package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
)

func NatsConnect() (*nats.Conn, error) {
	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		slog.Error("NatsConnect", "error", err)
		return nil, err
	}
	return nc, nil
}

func main() {
	nc, err := NatsConnect()
	if err != nil {
		slog.Error("Failed to connect to NATS", "error", err)
		return
	}
	defer nc.Close()

	js, err := nc.JetStream()
	if err != nil {
		slog.Error("Failed to get JetStream", "error", err)
		return
	}

	// Create durable consumer
	consumerConfig := &nats.ConsumerConfig{
		Durable:       "task-processor",
		DeliverPolicy: nats.DeliverAllPolicy,
		AckPolicy:     nats.AckExplicitPolicy,
		MaxDeliver:    3,
		AckWait:       30 * time.Second,
	}

	// Create or get existing consumer
	_, err = js.AddConsumer("TASKS", consumerConfig)
	if err != nil {
		slog.Error("Failed to add consumer", "error", err)
		return
	}

	// Subscribe with pull-based consumer
	sub, err := js.PullSubscribe("tasks.*", "task-processor")
	if err != nil {
		slog.Error("Failed to pull subscribe", "error", err)
		return
	}
	defer sub.Unsubscribe()

	slog.Info("Consumer started, waiting for messages...")

	// Create context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		slog.Info("Received shutdown signal")
		cancel()
	}()

	// Message processing loop
	for {
		select {
		case <-ctx.Done():
			slog.Info("Shutting down consumer")
			return
		default:
			// Fetch messages (up to 10 at a time)
			msgs, err := sub.Fetch(10, nats.MaxWait(5*time.Second))
			if err != nil {
				if err == nats.ErrTimeout {
					// No messages available, continue
					continue
				}
				slog.Error("Failed to fetch messages", "error", err)
				continue
			}

			for _, msg := range msgs {
				processMessage(msg)
			}
		}
	}
}

func processMessage(msg *nats.Msg) {
	slog.Info("Processing message",
		"subject", msg.Subject,
		"data", string(msg.Data),
		"sequence", msg.Reply)

	// Simulate work
	time.Sleep(100 * time.Millisecond)

	// Acknowledge the message
	if err := msg.Ack(); err != nil {
		slog.Error("Failed to ack message", "error", err)
		return
	}

	slog.Info("Message processed and acknowledged")
}
