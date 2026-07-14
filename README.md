# Where's My Pizza

Where's My Pizza is a backend service for processing restaurant pizza orders.
The project is built as a learning backend application with separate adapters for
HTTP, PostgreSQL, RabbitMQ, and domain logic.

The main flow is:

1. Accept an order through the HTTP API.
2. Validate and enrich the order data.
3. Store the order in PostgreSQL.
4. Publish order events to RabbitMQ for background workers.
5. Process kitchen and notification workflows asynchronously.

## RabbitMQ

RabbitMQ is used as the message broker between services. The order service
publishes order messages, while background workers consume them and perform
their own tasks, such as kitchen processing or notifications.

Messages are expected to use persistent delivery so they can survive broker
restarts when paired with durable queues and exchanges.

## Outbox

The project uses the outbox pattern to reduce the risk of losing messages
between saving an order in the database and publishing it to RabbitMQ.

Instead of relying only on direct publishing, the service can store an outgoing
message in an `outbox_messages` table as part of the same database transaction
as the order. A background publisher can then read unpublished outbox records
and send them to RabbitMQ.

This helps with reliability, but it does not magically give exactly-once
delivery. Consumers still need idempotency, for example by tracking processed
message IDs.

## Status

The project is still in development. The architecture, database schema, and
service wiring are being actively worked on, so build and run instructions are
not documented yet.
