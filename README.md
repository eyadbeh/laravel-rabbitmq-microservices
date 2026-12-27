# Laravel RabbitMQ Microservices

Two Laravel services that process an order without calling each other directly. The Order Service accepts an order, the Inventory Service reserves the stock, and RabbitMQ carries the events between them.

The project focuses on what goes wrong in this setup: lost events, duplicate deliveries, crashed workers and two workers taking the same stock.

## How an order flows

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Order Service
    participant R as RabbitMQ
    participant I as Inventory Service

    C->>O: POST /api/orders
    O->>O: Save order and outbox event in one transaction
    O-->>C: 202 Accepted (pending)
    O->>R: order.created, waits for broker confirm
    R->>I: order.created
    I->>I: Lock stock, reserve or reject, save outbox event
    I->>R: inventory.reserved or inventory.rejected
    R->>O: Result event
    O->>O: Order becomes confirmed or rejected
```

## What happens when something fails

| Problem | Answer in this project |
|---|---|
| The service crashes after saving the order but before publishing | The event is already in the `outbox_messages` table. `outbox:publish` sends it later and marks it as published only after the broker confirms it. |
| RabbitMQ delivers an event twice | Redis gives a quick check, and a unique key in `processed_messages` makes the final decision. |
| Redis is down | The database check still works. |
| The consumer crashes after the commit but before the acknowledgement | RabbitMQ redelivers the event, and the duplicate check skips it. |
| A temporary error | The message waits in a retry queue and is tried again, three times by default. |
| A message that can never succeed | It goes straight to the dead-letter queue. |
| Two workers want the same stock | The row is locked, and stock is reduced only if enough is left. |

## Run it locally

You need Docker, PHP 8.4 or later, and Composer.

```bash
docker compose up -d

cd order-service
composer install && cp .env.example .env && php artisan key:generate && php artisan migrate
php artisan rabbitmq:setup

cd ../inventory-service
composer install && cp .env.example .env && php artisan key:generate && php artisan migrate --seed
```

Run each of these in its own terminal:

| Folder | Command | Role |
|---|---|---|
| `order-service` | `php artisan serve --port=8001` | API |
| `order-service` | `php artisan outbox:publish --daemon` | Publishes order events |
| `order-service` | `php artisan orders:consume-results` | Applies stock results |
| `inventory-service` | `php artisan orders:consume` | Reserves stock |
| `inventory-service` | `php artisan outbox:publish --daemon` | Publishes stock results |

Then place an order. Product 50 starts with 100 units.

```bash
curl -X POST http://localhost:8001/api/orders \
  -H "Accept: application/json" -H "Content-Type: application/json" \
  -d '{"product_id": 50, "quantity": 3}'

curl http://localhost:8001/api/orders/1/status
```

The status changes from `pending` to `confirmed`. Order 1000 units to see a rejection. The RabbitMQ dashboard is at http://localhost:15672 (`demo` / `secret`).

## Tests

The tests use the real RabbitMQ and Redis containers, and SQLite for speed:

```bash
cd inventory-service && php artisan test
cd ../order-service && php artisan test
```

SQLite ignores `SELECT ... FOR UPDATE`, so the race test needs MySQL. It starts six worker processes that compete for 10 units and delivers each of the 60 orders twice. Exactly 10 must be reserved.

```bash
cd inventory-service
DB_CONNECTION=mysql DB_DATABASE=inventory_service_test php artisan test
```

## Where to look in the code

| File | What it shows |
|---|---|
| `order-service/app/Application/Commands/CreateOrder/CreateOrderHandler.php` | Transactional outbox |
| `inventory-service/app/Application/Commands/ReserveStock/ReserveStockHandler.php` | Duplicate check, locking and the result event in one transaction |
| `order-service/app/Infrastructure/Messaging/RabbitMQConsumer.php` | Acknowledgements, retries and the dead-letter queue |
| `order-service/app/Infrastructure/Messaging/RabbitMQPublisher.php` | Publisher confirms |

## Limits

- The API has no authentication.
- Two `outbox:publish` processes in the same service can send an event twice. The consumers skip the duplicate, but a larger system should claim rows with `SKIP LOCKED`.
- Published outbox rows and processed message ids are never cleaned up.
