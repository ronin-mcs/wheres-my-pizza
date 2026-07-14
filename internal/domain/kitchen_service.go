package domain

import (
	"context"
	"time"

	"wheres-my-pizza/internal/dbadapter"
	"wheres-my-pizza/internal/logging"
)

type KitchenService struct {
	logger    *logging.Logger
	dbadapter *dbadapter.DBAdapter
	rabbitmq  *RabbitMQ
}

func NewKitchenService(logger *logging.Logger, dbadapter *dbadapter.DBAdapter, rabbitmq RabbitMQ) *KitchenService {
	return &KitchenService{
		logger:    logger,
		dbadapter: dbadapter,
		rabbitmq:  rabbitmq,
	}
}

func (s *KitchenService) Start(ctx context.Context, workerName string, orderTypes []string, heartbeatInterval time.Duration, prefetch int) {
	// Register
	s.dbadapter.RegisterWorker(ctx, workerName, orderTypes)

	ch := 

}
