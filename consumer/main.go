package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	defaultRabbitMQURL = "amqp://guest:guest@localhost:5672/"
	defaultQueueName   = "order.events"
)

// OrderEvent represents the payload consumed from RabbitMQ.
type OrderEvent struct {
	Type    string `json:"type"`
	OrderID int    `json:"order_id"`
	User    string `json:"user"`
}

var errInvalidEvent = errors.New("invalid event payload")

func main() {
	logger := log.New(os.Stdout, "[consumer] ", log.LstdFlags)

	rabbitMQURL := getEnv("RABBITMQ_URL", defaultRabbitMQURL)
	queueName := getEnv("RABBITMQ_QUEUE", defaultQueueName)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	conn, err := amqp.Dial(rabbitMQURL)
	if err != nil {
		logger.Fatalf("connect to RabbitMQ: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		logger.Fatalf("open RabbitMQ channel: %v", err)
	}
	defer ch.Close()

	queue, err := ch.QueueDeclare(
		queueName,
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		logger.Fatalf("declare queue %q: %v", queueName, err)
	}

	if err := ch.Qos(1, 0, false); err != nil {
		logger.Fatalf("configure consumer QoS: %v", err)
	}

	deliveries, err := ch.Consume(
		queue.Name,
		"order-processing-consumer",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		logger.Fatalf("start consumer: %v", err)
	}

	logger.Printf("Listening for events on queue %q. Press Ctrl+C to stop.", queue.Name)

	for {
		select {
		case <-ctx.Done():
			logger.Println("Shutdown signal received. Consumer stopped.")
			return
		case delivery, ok := <-deliveries:
			if !ok {
				logger.Println("Delivery channel closed. Consumer stopped.")
				return
			}

			err := handleDelivery(logger, delivery)
			if err == nil {
				if ackErr := delivery.Ack(false); ackErr != nil {
					logger.Printf("acknowledge message: %v", ackErr)
				}
				continue
			}

			if errors.Is(err, errInvalidEvent) {
				logger.Printf("Discarding invalid message: %v", err)
				if rejectErr := delivery.Reject(false); rejectErr != nil {
					logger.Printf("reject message: %v", rejectErr)
				}
				continue
			}

			logger.Printf("Processing failed, requeueing message: %v", err)
			if nackErr := delivery.Nack(false, true); nackErr != nil {
				logger.Printf("nack message: %v", nackErr)
			}
		}
	}
}

func handleDelivery(logger *log.Logger, delivery amqp.Delivery) error {
	var event OrderEvent
	if err := json.Unmarshal(delivery.Body, &event); err != nil {
		return fmt.Errorf("%w: %v", errInvalidEvent, err)
	}

	logger.Printf("Received event: %s", event.Type)
	logger.Printf("Processing order %d for %s...", event.OrderID, event.User)

	// Sleep is used here to make the asynchronous processing visible in the terminal.
	time.Sleep(2 * time.Second)

	logger.Printf("Completed event: type=%s order_id=%d", event.Type, event.OrderID)
	return nil
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}

	return fallback
}
