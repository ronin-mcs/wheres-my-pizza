package main

import (
	"context"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

func setupRabbitMQForMode(ctx context.Context, mode string, cfg rabbitMQConfig, logger *appLogger) (*amqp.Connection, error) {
	switch mode {
	case modeOrderService, modeKitchenWorker, modeNotificationSubscriber:
		return setupRabbitMQ(ctx, cfg, logger)
	case modeTrackingService:
		return nil, nil
	default:
		return nil, nil
	}
}

func setupRabbitMQ(ctx context.Context, cfg rabbitMQConfig, logger *appLogger) (*amqp.Connection, error) {
	url := fmt.Sprintf(
		"amqp://%s:%s@%s:%d/",
		cfg.User,
		cfg.Password,
		cfg.Host,
		cfg.Port,
	)
	return amqp.Dial(url)
}
