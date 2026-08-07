package amqpadapter

import (
	"encoding/json"
	"fmt"
	"wheres-my-pizza/internal/domain"
	"wheres-my-pizza/internal/models"

	amqp "github.com/rabbitmq/amqp091-go"
)

func (r *RabbitMQ) ConsumeOrder(orderTypes []string) (chan domain.BrokerDelivery, error) {
	// result := []string{}
	result := make(chan domain.BrokerDelivery)

	ch, err := r.conn.Channel()
	if err != nil {
		r.logger.Error("open_channel", "failed to open channel", err)
		return nil, err
	}
	// defer ch.Close() // это может всё поломать

	// ============================== DLQ declare====================================================
	_, err = ch.QueueDeclare(
		"orders_dlq", // name
		true,         // durability
		false,        // auto-delete
		false,        // exclusive
		false,        // no wait,
		amqp.Table{
			amqp.QueueTypeArg: amqp.QueueTypeQuorum,
		},
	)
	if err != nil {
		r.logger.Error("declare_queue", "failed to declare dead letter queue", err)
		return nil, err
	}

	// ==================================================================================

	err = ch.ExchangeDeclare(
		"orders_topic", // name
		"topic",        // type
		true,           // durability
		false,          // auto-deleted
		false,          // internal
		false,          // no-wait
		nil,            // arguments
	)
	if err != nil {
		r.logger.Error("declare_exchange", "failed to declare exchange", err)
		return nil, err
	}

	queue, err := ch.QueueDeclare(
		"",    // name
		true,  // durable
		false, // auto-delete
		false, // exclusive
		false, // no-wait
		amqp.Table{
			"x-max-priority":            10,
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": "orders_dlq",
		},
	)
	if err != nil {
		r.logger.Error("declare_queue", "failed to declare kitchen queue", err)
		return nil, err
	}

	err = ch.Qos(
		1,     // prefetch count
		0,     // prefetch size
		false, // global
	)
	if err != nil {
		r.logger.Error("qos", "failed to set qos", err, "kitchen queue", queue.Name)
		return nil, err
	}

	for _, typeName := range orderTypes {
		routingKey := fmt.Sprintf("kitchen.%s.#", typeName)
		if err = ch.QueueBind(queue.Name, routingKey, "orders_topic", false, nil); err != nil {
			r.logger.Error("bind_queue", "failed to bind kitchen queue", err)
			return nil, err
		}
	}

	// // тут routing key подсоединить
	// if err = ch.QueueBind(queue.Name, "kitchen.#", "orders_topic", false, nil); err != nil {
	// 	r.logger.Error("bind_queue", "failed to bind kitchen queue", err)
	// 	return nil, err
	// }

	deliveries, err := ch.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		r.logger.Error("consume_orders", "failed to consume orders", err)
		return nil, err
	}

	// ============================ на случай если нужно вернуть []string =====================================================
	// for delivery := range deliveries {
	// 	if err = delivery.Ack(false); err != nil {
	// 		r.logger.Error("ack_order", "failed to acknowledge order", err)
	// 		return nil, err
	// 	}
	// 	result = append(result, delivery.Body)
	// }

	// return result, nil

	// ==================================================================================

	go func() {
		defer ch.Close()
		for delivery := range deliveries {
			order := &models.OrderMessage{}
			err = json.Unmarshal(delivery.Body, order)
			if err != nil {
				r.logger.Error("unmarshal_order", "failed to unmarshal order", err)
				return
			}
			ack := func() error {
				return delivery.Ack(false)
			}
			nack := func(requeue bool) error {
				return delivery.Nack(false, requeue)
			}
			brokerDelivery := domain.BrokerDelivery{
				Order: order,
				Ack:   ack,
				Nack:  nack,
				Close_chan: func() error {
					if err := delivery.Ack(false); err != nil {
						r.logger.Error("ack_order", "failed to acknowledge order", err)
						return err
					}
					ch.Close()
					return nil
				},
			}
			result <- brokerDelivery

		}
	}()

	return result, nil
}
