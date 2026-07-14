package amqpadapter

import (
	"context"
	"wheres-my-pizza/internal/logging"
	"wheres-my-pizza/internal/models"

	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQ struct {
	conn    *amqp.Connection
	loggger *logging.Logger
}

func NewRabbitMQ(logger *logging.Logger, conn *amqp.Connection) *RabbitMQ {
	return &RabbitMQ{
		conn:    conn,
		loggger: logger,
	}
}

func (r *RabbitMQ) PublishOrder(ctx context.Context, order *models.OutboxPayload) error {
	ch, err := r.conn.Channel()
	if err != nil {
		r.loggger.Error("open_channel", "failed to open channel", err)
		return err
	}

	err = ch.ExchangeDeclare(
		"order_topic", // name
		"topic",       // type
		true,          // durability
		false,         // auto-deleted
		false,         // internal
		false,         // no-wait
		nil,           // arguments
	)

	// routKey := fmt.Sprintf("kitchen.%s.%d", order.OrderType, order.Priority)
	err = ch.PublishWithContext(ctx,
		"orders_topic",   // exchange
		order.RoutingKey, // routing key
		true,             // mandatory
		false,            // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Priority:     uint8(order.Priority),
			Body:         order.PayloadJson,
			MessageId:    order.MessageID,
		})

	if err != nil {
		r.loggger.Error("publish_order_message", "failed to publish order message", err)
		return err
	}

	return nil
}
