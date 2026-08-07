package domain

import (
	"context"
	"wheres-my-pizza/internal/models"
)

// db adapter
type DBAdapter interface {
	SaveOrder(ctx context.Context, order *models.Order) error
	CheckHttpIdempotencyKey(ctx context.Context) error
	FetchUnpublishedOrders(ctx context.Context, batch_size int) ([]*models.OutboxPayload, error)
	ConfirmPublishedRecords(ctx context.Context, message_id string) error
	UpdateOrderStatus(ctx context.Context, workerName string, order *models.OrderMessage, status string) (error, string)
	RegisterWorker(ctx context.Context, workerName string, orderTypes []string) error
	SetWorkerOffline(ctx, workerName) error
}

// rabbitmq
type RabbitMQ interface {
	PublishOrder(ctx context.Context, order *models.OutboxPayload) error
	ConsumeOrder(ctx context.Context, workerName string, prefetch int) (chan BrokerDelivery, error)
	PublishStatusUpdate(ctx context.Context, workerName string, order *models.OrderMessage, old_status, new_status string) error
}

// Contract between amqp and domain
// (what domain expects from consuming method)
type BrokerDelivery struct {
	Order      *models.OrderMessage
	Ack        func() error
	Nack       func(requeue bool) error
	Close_chan func() error
}
