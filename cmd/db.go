package main

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"wheres-my-pizza/internal/dbadapter"
)

func setupDatabase(ctx context.Context, cfg dbadapter.PostgresConfig, logger *appLogger) (*pgxpool.Pool, error) {
	startupLogger := logger.WithRequestID("startup")

	db, err := dbadapter.ConnectPostgres(ctx, cfg)
	if err != nil {
		startupLogger.Error("db_connection_failed", "failed to connect to PostgreSQL database", err)
		return nil, err
	}

	startupLogger.Info("db_connected", "Connected to PostgreSQL database")

	if err := dbadapter.RunMigrations(ctx, db); err != nil {
		db.Close()
		startupLogger.Error("db_migration_failed", "failed to run database migrations", err)
		return nil, err
	}

	startupLogger.Info("db_migrations_completed", "Database migrations completed")

	return db, nil
}
