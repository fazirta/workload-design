package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	defaultRabbitMQURL = "amqp://guest:guest@localhost:5672/"
	defaultQueueName   = "order.events"
)

// OrderEvent represents a domain event published by the order service.
type OrderEvent struct {
	Type    string `json:"type"`
	OrderID int    `json:"order_id"`
	User    string `json:"user"`
}

func main() {
	logger := log.New(os.Stdout, "[producer] ", log.LstdFlags)

	rabbitMQURL := getEnv("RABBITMQ_URL", defaultRabbitMQURL)
	queueName := getEnv("RABBITMQ_QUEUE", defaultQueueName)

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

	events := []OrderEvent{
		{Type: "order.created", OrderID: 1, User: "Alice"},
		{Type: "order.paid", OrderID: 1, User: "Alice"},
		{Type: "order.shipped", OrderID: 1, User: "Alice"},
		{Type: "order.created", OrderID: 2, User: "Bob"},
		{Type: "order.paid", OrderID: 2, User: "Bob"},
		{Type: "order.created", OrderID: 3, User: "Charlie"},
	}

	logger.Printf("Connected to RabbitMQ. Publishing %d events to queue %q", len(events), queue.Name)

	for _, event := range events {
		body, err := json.Marshal(event)
		if err != nil {
			logger.Fatalf("marshal event %#v: %v", event, err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = ch.PublishWithContext(
			ctx,
			"",
			queue.Name,
			false,
			false,
			amqp.Publishing{
				ContentType:  "application/json",
				DeliveryMode: amqp.Persistent,
				Timestamp:    time.Now(),
				Type:         event.Type,
				Body:         body,
			},
		)
		cancel()
		if err != nil {
			logger.Fatalf("publish event %s: %v", event.Type, err)
		}

		logger.Printf("Sent event: type=%s order_id=%d user=%s", event.Type, event.OrderID, event.User)
		time.Sleep(700 * time.Millisecond)
	}

	logger.Println("All events were published successfully.")
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}

	return fallback
}
