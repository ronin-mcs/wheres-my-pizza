package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"wheres-my-pizza/internal/dbadapter"
	"wheres-my-pizza/internal/domain"
	"wheres-my-pizza/internal/httpadapter"
	"wheres-my-pizza/internal/logging"
)

const (
	modeOrderService           = "order-service"
	modeKitchenWorker          = "kitchen-worker"
	modeTrackingService        = "tracking-service"
	modeNotificationSubscriber = "notification-subscriber"
)

type appFlags struct {
	mode              string
	port              int
	maxConcurrent     int
	workerName        string
	orderTypes        []string
	heartbeatInterval time.Duration
	prefetch          int
	configPath        string
	help              bool
}

func main() {
	flags := parseFlags()

	if flags.help {
		printUsage()
		os.Exit(0)
	}

	if err := validateFlags(&flags); err != nil {
		fmt.Fprintf(os.Stderr, "invalid arguments: %v\n\n", err)
		printUsage()
		os.Exit(1)
	}

	logger := setupLogging(flags.mode)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := loadConfig(flags.configPath)
	if err != nil {
		logger.WithRequestID("startup").Error("config_load_failed", "failed to load config", err, "config", flags.configPath)
		os.Exit(1)
	}

	db, err := setupDatabaseForMode(ctx, flags.mode, cfg, logger)
	if err != nil {
		os.Exit(1)
	}
	if db != nil {
		defer db.Close()
	}

	rabbitConn, err := setupRabbitMQForMode(ctx, flags.mode, cfg.RabbitMQ, logger)
	if err != nil {
		logger.WithRequestID("startup").Error("rabbitmq_connection_failed", "failed to connect to RabbitMQ", err)
		os.Exit(1)
	}
	if rabbitConn != nil {
		defer rabbitConn.Close()
	}

	if err := run(ctx, flags, cfg, db, rabbitConn, logger); err != nil {
		logger.WithRequestID("shutdown").Error("service_failed", "service stopped with error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, flags appFlags, cfg appConfig, db *pgxpool.Pool, rabbitConn *amqp.Connection, logger *appLogger) error {
	switch flags.mode {
	case modeOrderService:
		return runOrderService(ctx, flags, cfg, db, rabbitConn, logger)
	case modeKitchenWorker:
		return runKitchenWorker(ctx, flags, cfg, db, rabbitConn, logger)
	case modeTrackingService:
		return runTrackingService(ctx, flags, cfg, db, logger)
	case modeNotificationSubscriber:
		return runNotificationSubscriber(ctx, flags, cfg, rabbitConn, logger)
	default:
		return fmt.Errorf("unknown mode %q", flags.mode)
	}
}

func runOrderService(
	ctx context.Context,
	flags appFlags,
	_ appConfig,
	_ *pgxpool.Pool,
	rabbitConn *amqp.Connection,
	logger *appLogger,
) error {
	addr := net.JoinHostPort("", strconv.Itoa(flags.port))
	orderService := domain.NewOrderService(logger, nil, nil)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	server := &http.Server{
		Addr:              addr,
		Handler:           httpadapter.NewOrderRouter(orderService, logger, flags.maxConcurrent),
		ReadHeaderTimeout: 5 * time.Second,
	}

	logger.WithRequestID("startup").Info(
		"service_started",
		"Order Service started",
		"port", flags.port,
		"max_concurrent", flags.maxConcurrent,
		"config", flags.configPath,
	)

	outboxErrCh := orderService.StartOutbox(runCtx)
	serverErrCh := make(chan error, 1)
	go func() {
		serverErrCh <- listenAndServe(
			runCtx,
			server,
			logger,
			"Order Service",
		)
	}()

	select {
	case err := <-serverErrCh:
		return err

	case err := <-outboxErrCh:
		cancel()
		<-serverErrCh
		return err
	}

	// return listenAndServe(ctx, server, logger, "Order Service")
}

func runKitchenWorker(
	ctx context.Context,
	flags appFlags,
	_ appConfig,
	db *pgxpool.Pool,
	rabbitConn *amqp.Connection,
	logger *appLogger,
) error {
	requestID := logging.NewRequestID()
	logger.WithRequestID(requestID).Info(
		"service_started",
		"Kitchen Worker started",
		"worker_name", flags.workerName,
		"order_types", flags.orderTypes,
		"heartbeat_interval", flags.heartbeatInterval.String(),
		"prefetch", flags.prefetch,
		"config", flags.configPath,
	)

	dbAdapter := dbadapter.NewDBAdapter(logger, db)
	kitchenService := domain.NewKitchenService(logger, dbAdapter, nil)

	err := kitchenService.Start(ctx, flags.workerName, flags.orderTypes, flags.heartbeatInterval, flags.prefetch)
	if err != nil {
		return err
	}
	<-ctx.Done() // я хз для чего оно тут стоил
	logger.WithRequestID("shutdown").Info("graceful_shutdown", "Kitchen Worker stopped", "worker_name", flags.workerName)

	return nil
}

func runTrackingService(ctx context.Context, flags appFlags, _ appConfig, _ *pgxpool.Pool, logger *appLogger) error {
	addr := net.JoinHostPort("", strconv.Itoa(flags.port))
	server := &http.Server{
		Addr:              addr,
		Handler:           httpadapter.NewTrackingRouter(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	logger.WithRequestID("startup").Info(
		"service_started",
		"Tracking Service started",
		"port", flags.port,
		"config", flags.configPath,
	)

	return listenAndServe(ctx, server, logger, "Tracking Service")
}

func runNotificationSubscriber(
	ctx context.Context,
	flags appFlags,
	_ appConfig,
	rabbitConn *amqp.Connection,
	logger *appLogger,
) error {
	logger.WithRequestID("startup").Info(
		"service_started",
		"Notification Subscriber started",
		"config", flags.configPath,
	)

	<-ctx.Done()
	logger.WithRequestID("shutdown").Info("graceful_shutdown", "Notification Subscriber stopped")

	return nil
}

func setupDatabaseForMode(ctx context.Context, mode string, cfg appConfig, logger *appLogger) (*pgxpool.Pool, error) {
	switch mode {
	case modeOrderService, modeKitchenWorker, modeTrackingService:
		return setupDatabase(ctx, cfg.Database, logger)
	case modeNotificationSubscriber:
		return nil, nil
	default:
		return nil, nil
	}
}

func listenAndServe(ctx context.Context, server *http.Server, logger *appLogger, serviceName string) error {
	errCh := make(chan error, 1)

	go func() {
		errCh <- server.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}

		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			return err
		}

		logger.WithRequestID("shutdown").Info("graceful_shutdown", serviceName+" stopped", "addr", server.Addr)

		return nil
	}
}
