package main

import (
	"log/slog"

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

func GetJetStream(nc *nats.Conn) (nats.JetStreamContext, error) {
	// Create a stream that persists messages
	js, err := nc.JetStream()
	if err != nil {
		slog.Error("GetJetStream", "error", err)
		return nil, err
	}

	// Configure stream
	streamConfig := &nats.StreamConfig{
		Name:     "TASKS",
		Subjects: []string{"tasks.*"},
		Storage:  nats.FileStorage,          // Persists to disk
		MaxAge:   24 * 60 * 60 * 1000000000, // 24 hours in nanoseconds
	}

	// Try to add stream, but ignore error if it already exists
	info, err := js.AddStream(streamConfig)
	if err != nil {
		// Check if stream already exists
		if streamInfo, streamErr := js.StreamInfo("TASKS"); streamErr == nil {
			slog.Info("Stream already exists", "stream", streamInfo.Config.Name)
			info = streamInfo
		} else {
			slog.Error("GetJetStream AddStream", "error", err)
			return nil, err
		}
	}

	slog.Info("=>", "x", info)

	// Publish - message is stored even without subscribers
	// js.Publish("tasks.work", []byte("work item"))
	return js, nil
}

func main() {
	nc, err := NatsConnect()
	if err != nil {
		slog.Error("Failed to connect to NATS", "error", err)
		return
	}
	defer nc.Close()

	js, err := GetJetStream(nc)
	if err != nil {
		slog.Error("Failed to get JetStream", "error", err)
		return
	}

	// Publish message with proper error handling
	pubAck, err := js.Publish("tasks.work", []byte("work item"))
	if err != nil {
		slog.Error("Failed to publish message", "error", err)
		return
	}

	slog.Info("Message published successfully",
		"stream", pubAck.Stream,
		"sequence", pubAck.Sequence,
		"domain", pubAck.Domain)
}
