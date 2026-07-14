package domain

import (
	"context"
	"wheres-my-pizza/internal/models"
)

// db adapter
type DBAdapter interface {
	SaveOrder(ctx context.Context, order *models.Order) error
	FetchUnpublishedOrders(ctx context.Context, batch_size int) ([]*models.OutboxPayload, error)
	ConfirmPublishedRecords(ctx context.Context, message_id string) error

	RegisterWorker(ctx context.Context, workerName string, orderTypes []string) error
}

// rabbitmq
type RabbitMQ interface {
	PublishOrder(ctx context.Context, order *models.OutboxPayload) error
}
