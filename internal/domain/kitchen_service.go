package domain

import (
	"context"
	"errors"
	"time"

	"wheres-my-pizza/internal/dbadapter"
	"wheres-my-pizza/internal/logging"
	"wheres-my-pizza/internal/models"
)

type KitchenService struct {
	logger    *logging.Logger
	dbadapter *dbadapter.DBAdapter
	rabbitmq  RabbitMQ
}

func NewKitchenService(logger *logging.Logger, dbadapter *dbadapter.DBAdapter, rabbitmq RabbitMQ) *KitchenService {
	return &KitchenService{
		logger:    logger,
		dbadapter: dbadapter,
		rabbitmq:  rabbitmq,
	}
}

func (s *KitchenService) Start(ctx context.Context, workerName string, orderTypes []string, heartbeatInterval time.Duration, prefetch int) error {

	// Register
	s.dbadapter.RegisterWorker(ctx, workerName, orderTypes)

	// channel with BrokerDelivery struct
	order_chan, err := s.rabbitmq.ConsumeOrder(ctx, workerName, prefetch)
	if err != nil {
		s.logger.Error("failed_to_consume_order", "failed to consume order from broker", err)
		return err
	}

	// Start to receive order
	s.logger.Info("start_to_receive_order", "Start to receive order from broker")
	for {
		select {
		case <-ctx.Done():
			err := s.dbadapter.SetWorkerOffline(ctx, workerName)
			if err != nil {
				return err
			}
		case <-time.After(heartbeatInterval):
			err := s.dbadapter.UpdateWorkerHeartbeat(ctx, workerName)
			if err != nil {
				return err
			}

		case d := <-order_chan:
			type errorWithStatus struct {
				error      error
				err_status string
			}

			exec := func(ctx context.Context, workerName string, order *models.OrderMessage) errorWithStatus {
				// Update the order's status to 'cooking' and set processed_by to the worker's name in the orders table.
				err, status := s.dbadapter.UpdateOrderStatus(ctx, workerName, d.Order, "cooking")
				if errors.Is(err, models.ErrOrderIdempotencyUpdateConflict) {
					// d.Ack()
				} else if err != nil {
					s.logger.Error("failed_to_update_order_status", "failed to update order status", err,
						"order_id", d.Order.ID, "old_status", "received", "new_status", "cooking")
					return errorWithStatus{error: err, err_status: status}
				}

				// Publish a Status Update Message to the notifications_fanout exchange.
				// since it's critical we nack message if it fails to publish
				for i := 0; i < 3; i++ {
					err = s.rabbitmq.PublishStatusUpdate(ctx, workerName, d.Order, "received", "cooking")
					if !errors.Is(err, models.ErrPublishConfirmNacked) {
						s.logger.Debug("publish_order_message", "publish confirm was not acked", err, "attempt", i)
						if i != 2 { // that's so disgusting, eww
							continue
						}
						s.logger.Error("failed_to_publish_status_update", "failed to publish status update to broker with final attempt", err)
					}
					if err != nil {
						s.logger.Error("failed_to_publish_status_update", "failed to publish status update to broker", err)
						return errorWithStatus{error: err, err_status: "fatal_error"}
					}
					// break

				}

				// Simulate cooking
				<-time.After(matchTimeWithType(d.Order.OrderType))
				s.logger.Info("cook", `Кющ-баран-кющ, гип-мири-мющ
				Дющан мющ
				Кющ-баран-кющ
				Кищ мари-нари
				Эээна
				Завидный Боттл-стритный
				Унунунум кищ-баран-кищ
				Кющ-бараш куш-бараш
				Вот такая вкусная еда от Старой Ветоши`)

				// Update the order's status to 'ready' and set processed_by to the worker's name in the orders table.
				err, status = s.dbadapter.UpdateOrderStatus(ctx, workerName, d.Order, "ready")
				if errors.Is(err, models.ErrOrderIdempotencyUpdateConflict) {
					// d.Ack()
				} else if err != nil {
					s.logger.Error("failed_to_update_order_status", "failed to update order status", err,
						"order_id", d.Order.ID, "old_status", "cooking", "new_status", "ready")
					return errorWithStatus{error: err, err_status: status}
				}

				// publish another Status Update Message to the notifications_fanout exchange.

				for i := 0; i < 3; i++ {
					err = s.rabbitmq.PublishStatusUpdate(ctx, workerName, d.Order, "cooking", "ready")
					if !errors.Is(err, models.ErrPublishConfirmNacked) {
						s.logger.Debug("publish_order_message", "publish confirm was not acked", err, "attempt", i)
						if i != 2 {
							continue
						}
						s.logger.Error("failed_to_publish_status_update", "failed to publish status update to broker with final attempt", err)
					}
					if err != nil {
						s.logger.Error("failed_to_publish_status_update", "failed to publish status update to broker", err)
						return errorWithStatus{error: err, err_status: "fatal_error"}
					}
					// break
				}
				return errorWithStatus{error: nil, err_status: ""}
			}

			err := exec(ctx, workerName, d.Order)
			if !func(err errorWithStatus) bool {
				switch err.err_status {
				case "dlq", "requeue", "fatal_error", "":
					return true
				default:
					return false
				}
			}(err) {
				return err.error
			}

			routing_done := make(chan struct{})
			defer close(routing_done)
			go func() {
				switch err.err_status {
				case "dlq":
					d.Nack(false)
				case "requeue":
					d.Nack(true)
				case "fatal_error":
					// отправить все qos=1 в requeue
					d.Nack(false)
					return err.error
				case "":
					d.Ack()
				}
				routing_done <- struct{}{}
			}()

			select {
			case <-routing_done:
				return nil
			case <-ctx.Done():
				d.Nack(false)
				return ctx.Err()
			}
		}
	}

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
