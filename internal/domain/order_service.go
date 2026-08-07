package domain

import (
	"context"
	"encoding/json"
	"fmt"

	"wheres-my-pizza/internal/logging"
	"wheres-my-pizza/internal/models"
)

type OrderService struct {
	logger    *logging.Logger
	dbadapter DBAdapter
	rabbitmq  RabbitMQ
}

func NewOrderService(logger *logging.Logger, dbadapter DBAdapter, rabbitmq RabbitMQ) *OrderService {
	return &OrderService{
		logger:    logger,
		dbadapter: dbadapter,
		rabbitmq:  rabbitmq,
	}
}

func (s *OrderService) StartOutbox(ctx context.Context) <-chan error {
	err_chan := make(chan error, 1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return

			default:
				// check unpublished orders
				orders, err := s.dbadapter.FetchUnpublishedOrders(ctx, 10)
				// обрабатываем только фатальные ошибки
				// if err ==
				if err != nil {
					s.logger.Error("fetch_unpublished_orders", "failed to fetch unpublished orders from outbox db table", err)
				}
				for _, order := range orders {
					for i := 0; i < 3; i++ {
						err := s.rabbitmq.PublishOrder(ctx, order)
						// обрабатываем только фатальные ошибки
						// if err == 
						if err != nil {
							s.logger.Error("publish_order", fmt.Sprintf("failed to publish order to rabbitmq. Attempt: %d", i), err)
						} else {
							if err := s.dbadapter.ConfirmPublishedRecords(ctx, order.MessageID); err != nil {
								s.logger.Error("confirm_published_orders", "failed to update outbox db table for confirmation", err)
							}
							break
						}
						if i == 3 {
							s.logger.Error("publish_order", "failed to publish order to rabbitmq after 3 attempts", err)
						}
					}

				}
			}
		}
	}()
	return err_chan
}


func (s *OrderService) CreateOrder(ctx context.Context, order *models.Order) error {
	err := s.dbadapter.CheckHttpIdempotencyKey(ctx)
	if err != nil {
		return err
	}

	payload, err := json.Marshal(models.NewOrderMessage(order))
	if err != nil {
		s.logger.Error("marshal_order", "failed to marshal order sir", err)
		return err
	}
	orderPayload := &models.OutboxPayload{
		MessageID:   logging.NewRequestID(),
		PayloadJson: payload,
		Priority:    order.Priority,
		RoutingKey:  fmt.Sprintf("kitchen.%s.%d", order.OrderType, order.Priority),
	}

	if err := s.dbadapter.SaveOrder(ctx, order); err != nil {
		s.logger.Error("save_order", "failed to save order to db", err)
		return err
	}

	if err := s.rabbitmq.PublishOrder(ctx, orderPayload); err != nil {
		s.logger.Error("publish_order", "failed to publish order to rabbitmq", err)
		return err
	}

	return nil
}

// надо между публиковать заказ с другим контекстом timeout и пробовать
// публиковать еще раз пока не будет timeexceed

// можно и сделать outbox механиз где будет жить отдельная горутина которая будет чекать в дб и публиковать
