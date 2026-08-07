package amqpadapter

import (
	"context"
	"encoding/json"
	"errors"
	"time"
	"wheres-my-pizza/internal/logging"
	"wheres-my-pizza/internal/models"

	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQ struct {
	conn   *amqp.Connection
	logger *logging.Logger
}

func NewRabbitMQ(logger *logging.Logger, conn *amqp.Connection) *RabbitMQ {
	return &RabbitMQ{
		conn:   conn,
		logger: logger,
	}
}

func (r *RabbitMQ) PublishOrder(ctx context.Context, order *models.OutboxPayload) error {
	ch, err := r.conn.Channel()
	if err != nil {
		r.logger.Error("open_channel", "failed to open channel", err)
		return err
	}
	defer ch.Close()

	err = ch.Confirm(false)
	if err != nil {
		r.logger.Error("open_channel", "failed to enable publishing confirmations", err)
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
	confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx,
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
		},
	)
	if err != nil {
		r.logger.Error("publish_order_message", "failed to publish order message", err)
		return err
	}

	timer_context, cancel := context.WithTimeout(ctx, 5*time.Second)
	acked, err := confirm.WaitContext(timer_context)
	cancel()
	if err != nil {
		r.logger.Error("publish_order_message", "failed to confirm publishing", err)
		return err
	}
	if !acked {
		r.logger.Error("publish_order_message", "message was not acked", err, "delivery_tag", confirm.DeliveryTag)
		return err
	}

	return nil
}

func (r *RabbitMQ) PublishStatusUpdate(ctx context.Context, workerName string, order *models.OrderMessage, old_status, new_status string) error {
	exec := func(ctx context.Context, workerName string, order *models.OrderMessage, old_status, new_status string) error {
		ch, err := r.conn.Channel()
		if err != nil {
			r.logger.Error("open_channel", "failed to open channel", err)
			return err
		}
		defer ch.Close()

		err = ch.Confirm(false)
		if err != nil {
			r.logger.Error("open_channel", "failed to enable publishing confirmations", err)
			return err
		}

		err = ch.ExchangeDeclare(
			"status_updates", // name
			"fanout",         // type
			true,             // durability
			false,            // auto-delete
			false,            // internal
			false,            // no-wait
			nil,
		)

		body, err := json.Marshal(&models.StatusUpdateMessage{
			OrderNumber:             order.OrderNumber,
			OldStatus:               old_status,
			NewStatus:               new_status,
			ChangedBy:               workerName,
			Timestamp:               time.Now(),
			EstimatedCompletionTime: time.Now().Add(matchTimeWithType(order.OrderType)),
		})
		if err != nil {
			r.logger.Error("publish_order_message", "failed to marshal order message", err)
			return err
		}

		confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx,
			"status_updates",
			"",
			false,
			false,
			amqp.Publishing{
				Body:         []byte(body),
				ContentType:  "json/application",
				DeliveryMode: amqp.Persistent,
			},
		)

		timer_context, cancel := context.WithTimeout(ctx, 5*time.Second)
		acked, err := confirm.WaitContext(timer_context)
		cancel()
		if err != nil {
			r.logger.Error("publish_order_message", "failed to confirm publishing", err)
			return err
		}
		if !acked {
			r.logger.Debug("publish_order_message", "message was not acked", err, "delivery_tag", confirm.DeliveryTag)
			return models.ErrPublishConfirmNacked
		}
		return nil
	}

	// ============================ Retry logic ====================================

	var err error
	for i := 0; i < 3; i++ {
		err = exec(ctx, workerName, order, old_status, new_status)
		var amqpErr *amqp.Error
		if errors.As(err, &amqpErr) {
			switch amqpErr.Code {
			case amqp.ConnectionForced, amqp.InternalError:
				r.logger.Error("publish_order_message", "failed to publish order message due to transient error", err, "attempt", i+1)
				time.Sleep(1 * time.Second)
				continue
			default:
				return err
			}
		}
	}
	return err
}

func matchTimeWithType(orderType string) time.Duration {
	switch orderType {
	case "delivery":
		return 12 * time.Second
	case "takeout":
		return 10 * time.Second
	case "dine_in":
		return 8 * time.Second
	default:
		return 0
	}
}
