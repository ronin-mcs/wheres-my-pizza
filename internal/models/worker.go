package models

import "time"

type Worker struct {
	ID         int
	WorkerName string
	Type       string

	Created_at time.Time
	Last_seen  time.Time

	Status           string
	Orders_processed int

	Heartbeat_interval time.Duration
	Prefetch           int
}
