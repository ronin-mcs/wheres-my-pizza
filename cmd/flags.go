package main

import (
	"errors"
	"flag"
	"fmt"
	"strings"
	"time"
)

func printUsage() {
	fmt.Println(`wheres-my-pizza
Usage:
  restaurant-system --mode=order-service --port=3000
  restaurant-system --mode=kitchen-worker --worker-name="chef_anna" --prefetch=1
  restaurant-system --mode=kitchen-worker --worker-name="chef_mario" --order-types="dine_in"
  restaurant-system --mode=tracking-service --port=3002
  restaurant-system --mode=notification-subscriber
  restaurant-system --help

Options:
  --help                    Show this screen.
  --mode value              Required. Service mode: order-service, kitchen-worker, tracking-service, notification-subscriber.
  --port N                  HTTP port. Default: 3000 for order-service, 3002 for tracking-service.
  --max-concurrent N        Maximum concurrent orders to process. Default: 50.
  --worker-name name        Unique kitchen worker name. Required for kitchen-worker.
  --order-types types       Comma-separated order types, for example: dine_in,takeout. Optional for kitchen-worker.
  --heartbeat-interval N    Interval in seconds between heartbeats. Default: 30.
  --prefetch N              RabbitMQ prefetch count. Default: 1.
  --config path             Configuration file path. Default: config.yaml.`)
}

func parseFlags() appFlags {
	help := flag.Bool("help", false, "Show help")
	mode := flag.String("mode", "", "Service mode")
	port := flag.Int("port", 0, "HTTP port")
	maxConcurrent := flag.Int("max-concurrent", 50, "Maximum concurrent orders")
	workerName := flag.String("worker-name", "", "Kitchen worker name")
	orderTypes := flag.String("order-types", "", "Comma-separated order types")
	heartbeatInterval := flag.Int("heartbeat-interval", 30, "Heartbeat interval in seconds")
	prefetch := flag.Int("prefetch", 1, "RabbitMQ prefetch count")
	configPath := flag.String("config", "config.yaml", "Configuration file path")

	flag.Parse()

	return appFlags{
		mode:              strings.TrimSpace(*mode),
		port:              *port,
		maxConcurrent:     *maxConcurrent,
		workerName:        strings.TrimSpace(*workerName),
		orderTypes:        splitCSV(*orderTypes),
		heartbeatInterval: time.Duration(*heartbeatInterval) * time.Second,
		prefetch:          *prefetch,
		configPath:        strings.TrimSpace(*configPath),
		help:              *help,
	}
}

func validateFlags(flags *appFlags) error {
	if flags.mode == "" {
		return errors.New("--mode is required")
	}

	switch flags.mode {
	case modeOrderService:
		if flags.port == 0 {
			flags.port = 3000
		}
		if err := validatePort(flags.port); err != nil {
			return err
		}
		if flags.maxConcurrent < 1 {
			return errors.New("--max-concurrent must be greater than 0")
		}
	case modeKitchenWorker:
		if flags.workerName == "" {
			return errors.New("--worker-name is required for kitchen-worker")
		}
		if flags.heartbeatInterval <= 0 {
			return errors.New("--heartbeat-interval must be greater than 0")
		}
		if flags.prefetch < 1 {
			return errors.New("--prefetch must be greater than 0")
		}
		if err := validateOrderTypes(flags.orderTypes); err != nil {
			return err
		}
	case modeTrackingService:
		if flags.port == 0 {
			flags.port = 3002
		}
		if err := validatePort(flags.port); err != nil {
			return err
		}
	case modeNotificationSubscriber:
	default:
		return fmt.Errorf("unknown mode %q", flags.mode)
	}

	if flags.configPath == "" {
		return errors.New("--config must not be empty")
	}

	return nil
}

func validatePort(port int) error {
	if port < 1 || port > 65535 {
		return fmt.Errorf("--port must be between 1 and 65535, got %d", port)
	}

	return nil
}

func validateOrderTypes(orderTypes []string) error {
	allowed := map[string]bool{
		"dine_in":  true,
		"takeout":  true,
		"delivery": true,
	}

	for _, orderType := range orderTypes {
		if !allowed[orderType] {
			return fmt.Errorf("unknown order type %q", orderType)
		}
	}

	return nil
}

func splitCSV(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}

	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))

	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}

	return result
}
