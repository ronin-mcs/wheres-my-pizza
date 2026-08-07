package dbadapter

import (
	"context"
	"encoding/json"
	"errors"
	"time"
	"wheres-my-pizza/internal/logging"

	"github.com/jackc/pgx/v5"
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

func (r *DBAdapter) UpdateWorkerHeartbeat(ctx context.Context, workerName string) error {
	exec := func(ctx context.Context, workerName string) error {
		query := `
		update workers
		set last_seen = ()NOW,
		set status = online`

		tag, err := r.db.Exec(ctx, query)
		if tag.RowsAffected() == 0 {
			r.logger.Error("update_worker_heartbeat", "failed to update worker heartbeat", err)
			return pgx.ErrNoRows
		}
		if err != nil {
			r.logger.Error("update_worker_heartbeat", "failed to update worker heartbeat", err)
			return err
		}
		return nil
	}

	// ============================== Retry logic ====================================================
	var err error
	for i := 0; i < 3; i++ {
		err = exec(ctx, workerName)
		if err == nil {
			return nil
		}
		if err != nil && r.ResolveTransientError(err) {
			<-time.After(2 * time.Second)
			continue
		}
	}
	return err
}

func (r *DBAdapter) SetWorkerOffline(ctx context.Context, workerName string) error {
	query := `
	update workers
	set status = "offline"
	where name = $1
	`

	tag, err := r.db.Exec(ctx, query, workerName)
	if err != nil {
		r.logger.Error("set_worker_offline", "failed to set worker offline", err)
		return err
	}
	if tag.RowsAffected() == 0 {
		r.logger.Error("set_worker_offline", "failed to set worker offline", pgx.ErrNoRows)
		return pgx.ErrNoRows
	}

	return nil
}
