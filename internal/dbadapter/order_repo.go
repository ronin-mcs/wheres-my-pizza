package dbadapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"wheres-my-pizza/internal/logging"
	"wheres-my-pizza/internal/models"

	"github.com/jackc/pgx/v5"
)

func (r *DBAdapter) SaveOrder(ctx context.Context, order *models.Order) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		r.logger.Error("db_transaction_failed", "failed to begin order transaction", err, "stage", "begin")
		return fmt.Errorf("begin order transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var orderDate time.Time
	var sequence int
	err = tx.QueryRow(ctx, `
		insert into order_number_sequences ("date", "last_number")
		values ((current_timestamp at time zone 'UTC')::date, 1)
		on conflict ("date")
		do update set "last_number" = order_number_sequences."last_number" + 1
		returning "date", "last_number"
	`).Scan(&orderDate, &sequence)
	if err != nil {
		r.logger.Error("db_transaction_failed", "failed to generate order number", err, "stage", "generate_order_number")
		return fmt.Errorf("generate order number: %w", err)
	}

	orderNumber := fmt.Sprintf("ORD_%s_%03d", orderDate.Format("20060102"), sequence)
	status := "received"

	var orderID int
	var createdAt time.Time
	var updatedAt time.Time
	err = tx.QueryRow(ctx, `
		insert into orders (
			"number",
			"customer_name",
			"type",
			"table_number",
			"delivery_address",
			"total_amount",
			"priority",
			"status"
		)
		values ($1, $2, $3, $4, $5, $6, $7, $8)
		returning "id", "created_at", "updated_at"
	`,
		orderNumber,
		order.CustomerName,
		order.OrderType,
		order.TableNumber,
		order.DeliveryAddress,
		order.TotalAmount,
		order.Priority,
		status,
	).Scan(&orderID, &createdAt, &updatedAt)
	if err != nil {
		r.logger.Error("db_transaction_failed", "failed to insert order", err, "stage", "insert_order")
		return fmt.Errorf("insert order: %w", err)
	}

	for index, item := range order.Items {
		_, err = tx.Exec(ctx, `
			insert into order_items ("order_id", "name", "quantity", "price")
			values ($1, $2, $3, $4)
		`, orderID, item.Name, item.Quantity, item.Price)
		if err != nil {
			r.logger.Error(
				"db_transaction_failed",
				"failed to insert order item",
				err,
				"stage", "insert_order_item",
				"item_index", index,
			)
			return fmt.Errorf("insert order item: %w", err)
		}
	}

	_, err = tx.Exec(ctx, `
		insert into order_status_log ("order_id", "status", "changed_by")
		values ($1, $2, $3)
	`, orderID, status, "order-service")
	if err != nil {
		r.logger.Error("db_transaction_failed", "failed to insert initial order status", err, "stage", "insert_order_status")
		return fmt.Errorf("insert initial order status: %w", err)
	}

	payload := models.NewOrderMessage(order)
	payload_json, err := json.Marshal(payload)
	if err != nil {
		r.logger.Error("db_transaction_failed", "failed to marshal order message", err, "stage", "marshal_order_message")
		return fmt.Errorf("marshal order message: %w", err)
	}

	_, err = tx.Exec(ctx, `
		insert into outbox_messages ("message_id", "order_id", "exchange", "routing_key", "payload", "published_at", "attempts", "last_error")
		values ($1, $2, $3, $4, $5, $6, $7, $8)
	`, logging.NewRequestID(), order.ID, "order_topic", fmt.Sprintf("kitchen.%s.%d", order.OrderType, order.Priority), payload_json, time.Time{}, 0, "")
	if err != nil {
		r.logger.Error("db_transaction_failed", "failed to insert outbox message", err, "stage", "insert_outbox_message")
		return fmt.Errorf("insert outbox message: %w", err)
	}

	if err = tx.Commit(ctx); err != nil {
		r.logger.Error("db_transaction_failed", "failed to commit order transaction", err, "stage", "commit")
		return fmt.Errorf("commit order transaction: %w", err)
	}

	order.ID = orderID
	order.OrderNumber = orderNumber
	order.Status = status
	order.CreatedAt = createdAt
	order.UpdatedAt = updatedAt
	r.logger.Debug("order_saved", "Order saved to database", "order_id", orderID, "order_number", orderNumber)

	return nil
}

func (r *DBAdapter) CheckHttpIdempotencyKey(ctx context.Context) error {
	var result string
	err := r.db.QueryRow(ctx, "select http_idempotenct_key from orders").Scan(&result)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		r.logger.Error("query_http_idempotency_key", "failed to query http idempotency key", err)
		return err
	}
	if ctx.Value("http_idempotency_key") == result {
		return models.ErrHttpIdempotencyKeyConflict
	}
	r.logger.Error("check_http_idempotency_key", "unexpected function behavior", nil)
	return nil
}

func (r *DBAdapter) FetchUnpublishedRecords(ctx context.Context, batch_size int) ([]*models.OutboxPayload, error) {
	records := []*models.OutboxPayload{}
	rows, err := r.db.Query(ctx, "select message_id, payload, priority, routing_key from outbox_messages where published_at is null for update skip locked limit $1", batch_size)
	if err != nil {
		r.logger.Error("fetch_unpublished_orders", "failed to query outbox db table", err)
		return nil, err
	}
	for rows.Next() {
		var record models.OutboxPayload
		rows.Scan(&record.MessageID, &record.PayloadJson, &record.Priority, &record.RoutingKey)
		records = append(records, &record)
	}
	return records, nil
}

func (r *DBAdapter) ConfirmPublishedRecords(ctx context.Context, message_id string) error {
	_, err := r.db.Exec(ctx, "update outbox_messages set published_at = now() where message_id = $1", message_id)
	if err != nil {
		r.logger.Error("confirm_published_orders", "failed to update outbox db table", err)
		return err
	}
	return nil
}

func (r *DBAdapter) UpdateOrderStatus(ctx context.Context, workerName string, order *models.OrderMessage, status string) (error, string) {
	exec := func(ctx context.Context, workerName string, order *models.OrderMessage, status string) error {
		tx, err := r.db.Begin(ctx)
		if err != nil {
			r.logger.Error("db_transaction_failed", "failed to begin order status update transaction", err, "stage", "begin")
			return err
		}
		defer func() {
			err = tx.Rollback(ctx)
			if err != nil {
				r.logger.Error("db_transaction_failed", "failed to rollback order status update transaction", err, "stage", "rollback")
			}
		}()

		err = r.validateStatusChange(ctx, tx, workerName, order, status)
		if err != nil {
			return err
		}

		query := `
			update orders set 
			status = $3,
			processed_by = $1
			WHERE order_id = $2 
		`
		tag, err := tx.Exec(ctx, query, workerName, order.ID, status)
		if tag.RowsAffected() == 0 {
			r.logger.Error("db_transaction_failed", "no rows updated in order status update", err, "stage", "update_order_status")
			return pgx.ErrNoRows
		}

		if err != nil {
			r.logger.Error("db_transaction_failed", "failed to update order status", err, "stage", "update_order_status")
			return err
		}

		query = `
			insert into order_status_log(order_id, status, changed_by) values($1, $3, $2)`
		tag, err = tx.Exec(ctx, query, order.ID, workerName, status)
		if tag.RowsAffected() == 0 {
			return errors.New("no rows inserted in order status log")
		}
		if err != nil {
			r.logger.Error("db_transaction_failed", "failed to insert order status log", err, "stage", "insert_order_status_log")
			return err
		}

		err = tx.Commit(ctx)
		if err != nil {
			r.logger.Error("db_transaction_failed", "failed to commit order status update transaction", err, "stage", "commit")
			return err
		}
		return nil
	}

	var err error
	for i := 0; i < 5; i++ {
		err = exec(ctx, workerName, order, status)
		if err == nil {
			break
		}
		if err != nil && r.ResolveTransientError(err) {
			r.logger.Debug("retrying_order_status_update", "retrying order status update", err,
				"workerName", workerName, "order_id", order.ID, "new_status", status, "attempt", i+1)
			<-time.After(2 * time.Second)
			continue
		}
	}

	resolveErrorStatus := func(err error) string {
		var netErr net.Error
		var pgErr *pgconn.pgError
		switch {
		case errors.Is(err, context.Canceled),
			errors.Is(err, context.DeadlineExceeded),
			errors.Is(err, io.EOF),
			errors.As(err, &netErr),
			errors.As(err, &pgErr) && (pgErr.Code == "57P01" || pgErr.Code == "57P02" || pgErr.Code == "57P03"),
			errors.As(err, &pgErr) && pgErr.Code == "40P01",
			errors.As(err, &pgErr) && pgErr.Code == "55P03":
			return "fatal_error"
		case errors.Is(err, pgx.ErrNoRows),
			errors.Is(err, models.ErrStatusChangeNotAllowed):
			return "dlq_error"
		case err == nil:
			return ""
		default:
			return "fatal_error"
		}
	}

	return err, resolveErrorStatus(err)
}

func (r *DBAdapter) validateStatusChange(ctx context.Context, tx pgx.Tx, workerName string, order *models.OrderMessage, status string) error {
	var old_status *string
	err := tx.QueryRow(ctx, "select status from orders where order_id = $1 for update", order.ID).Scan(&old_status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			r.logger.Error("validate_status_change", "order does not exist", err, "order_id", order.ID)
			return err
		}
		r.logger.Error("validate_status_change", "failed to query order status", err, "order_id", order.ID)
		return err
	}

	switch status {
	case "cooking":
		if *old_status == "cancel" {
			r.logger.Debug("data_confilict", "status cannot be changed from cancel to cooking",
				"order_id", order.ID, "workerName", workerName, "old_status", *old_status, "new_status", status)
			return models.ErrStatusChangeNotAllowed
		}
		if *old_status != "received" {
			r.logger.Debug("idempotent_conflict", "order is already being processed",
				"order_id", order.ID, "workerName", workerName, "old_status", *old_status, "new_status", status)
			return models.ErrOrderIdempotencyUpdateConflict
		}
	case "ready":
		if *old_status == "cancel" {
			r.logger.Debug("data_confilict", "status cannot be changed from cancel to ready",
				"order_id", order.ID, "workerName", workerName, "old_status", *old_status, "new_status", status)
			return models.ErrStatusChangeNotAllowed
		}
		if *old_status == "received" {
			r.logger.Debug("data_confilict", "status cannot be changed from received to ready",
				"order_id", order.ID, "workerName", workerName, "old_status", *old_status, "new_status", status)
			return models.ErrStatusChangeNotAllowed
		}
		if *old_status != "cooking" {
			r.logger.Debug("idempotent_conflict", "order is already being processed",
				"order_id", order.ID, "workerName", workerName, "old_status", *old_status, "new_status", status)
			return models.ErrOrderIdempotencyUpdateConflict
		}

	}

	return nil

}

func (r *DBAdapter) ResolveTransientError(err error) bool {
	var netErr net.Error
	var pgErr *pgconn.pgError
	switch {
	case errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, io.EOF),
		errors.As(err, &netErr),
		errors.As(err, &pgErr) && (pgErr.Code == "57P01" || pgErr.Code == "57P02" || pgErr.Code == "57P03"),
		errors.As(err, &pgErr) && pgErr.Code == "40P01",
		errors.As(err, &pgErr) && pgErr.Code == "55P03":
		return true
	default:
		return false
	}
}
