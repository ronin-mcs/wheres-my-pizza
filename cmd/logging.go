package main

import "wheres-my-pizza/internal/logging"

type appLogger = logging.Logger

func setupLogging(service string) *appLogger {
	return logging.Setup(service)
}
