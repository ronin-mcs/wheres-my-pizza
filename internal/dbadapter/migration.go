package dbadapter

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

func RunMigrations(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, `
		create table if not exists orders (
			"id"               serial        primary key,
			"created_at"       timestamptz   not null default now(),
			"updated_at"       timestamptz   not null default now(),
			"number"           text          unique not null,
			"customer_name"    text          not null,
			"type"             text          not null check (type in ('dine_in', 'takeout', 'delivery')),
			"table_number"     integer,
			"delivery_address" text,
			"total_amount"     decimal(10,2) not null,
			"priority"         integer       default 1,
			"status"           text          default 'received',
			"processed_by"     text,
			"completed_at"     timestamptz
			"http_idempotency_key" text unique not null
		);

		Create index if not exists orders_http_idempotency_key_idx 
		on orders (http_idempotency_key)
		where http_idempotency_key is not null;

		create table if not exists order_items (
			"id"         serial        primary key,
			"created_at" timestamptz   not null default now(),
			"order_id"   integer       references orders(id),
			"name"       text          not null,
			"quantity"   integer       not null,
			"price"      decimal(8,2)  not null
		);

		create table if not exists order_status_log (
			"id"         serial      primary key,
			"created_at" timestamptz not null default now(),
			"order_id"   integer     references orders(id),
			"status"     text,
			"changed_by" text,
			"changed_at" timestamptz default current_timestamp,
			"notes"      text
		);

		create table if not exists workers (
			"id"               serial      primary key,
			"created_at"       timestamptz not null default now(),
			"name"             text        unique not null,
			"type"             text        not null,
			"status"           text        default 'online',
			"last_seen"        timestamptz default current_timestamp,
			"orders_processed" integer     default 0
		);

		create table if not exists order_number_sequences (
			"date"        date    primary key,
			"last_number" integer not null
		);

		create table if not exists outbox_messages (
			"id"           bigserial   primary key,
			"message_id"   text        unique not null,
			"order_id"     integer     not null references orders(id),
			"exchange"     text        not null,
			"routing_key"  text        not null,
			"payload"      jsonb       not null,
			"created_at"   timestamptz not null default now(),
			"published_at" timestamptz,
			"attempts"     integer     not null default 0 check (attempts >= 0),
			"last_error"   text
		);

		create index if not exists outbox_messages_unpublished_idx
			on outbox_messages (created_at)
			where published_at is null;

		create table if not exists processed_messages (
			"message_id"  text        primary key,
			"processed_at" timestamptz not null default now()
		);
	`)

	return err
}
