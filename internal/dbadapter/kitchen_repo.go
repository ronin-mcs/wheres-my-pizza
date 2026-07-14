package dbadapter

import (
	"context"
	"encoding/json"
	"errors"
	"wheres-my-pizza/internal/logging"

	"github.com/jackc/pgx/v5/pgxpool"
)

type DBAdapter struct {
	db     *pgxpool.Pool
	logger *logging.Logger
}

func NewDBAdapter(logger *logging.Logger, db *pgxpool.Pool) *DBAdapter {
	return &DBAdapter{
		db:     db,
		logger: logger,
	}
}

func (r *DBAdapter) RegisterWorker(ctx context.Context, workerName string, orderTypes []string) error {
	var name string
	var status string
	err := r.db.QueryRow(ctx, "select worker_name, status from workers where worker_name = $1", workerName).Scan(&name, &status)
	if err != nil {
		r.logger.Error("register_worker", "failed to select worker from db", err)
		return err
	}

	ordertype_json := []byte(`[]`)
	if len(orderTypes) > 0 {
		ordertype_json, err = json.Marshal(orderTypes)
		if err != nil {
			r.logger.Error("register_worker", "failed to marshal orderTypes", err)
			return err
		}
	}

	if name == "" {
		_, err := r.db.Exec(ctx, "insert into workers (name, type) values ($1, $2)", workerName, ordertype_json)
		if err != nil {
			r.logger.Error("insert_worker", "failed to insert worker into db", err)
			return err
		}
		return nil
	}

	if status == "online" {
		r.logger.Error("register_worker", "failed to register worker", errors.New("worker registration failed"))
		return errors.New("worker registration failed")
	}

	commandTag, err := r.db.Exec(ctx, "update workers set status = 'online', type = $1 where name = $2", ordertype_json, workerName)
	if err != nil {
		r.logger.Error("update_worker_status", "failed to update worker status", err)
		return err
	}
	if commandTag.RowsAffected() != 1 {
		r.logger.Error("update_worker_status", "failed to update worker status", errors.New("No row found to delete"))
		return errors.New("No row found to delete")
	}
	return nil
}
