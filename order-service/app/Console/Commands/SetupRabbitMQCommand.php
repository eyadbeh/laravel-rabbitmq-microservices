<?php

namespace App\Console\Commands;

use App\Infrastructure\Messaging\RabbitMQConnection;
use Illuminate\Console\Command;

/**
 * Declares the complete RabbitMQ topology for the microservices architecture.
 *
 * This command is idempotent — safe to run repeatedly.
 * It declares ALL exchanges, queues, bindings, retry queues, and dead letter
 * infrastructure for both directions of communication.
 *
 * Topology:
 *
 * Direction 1: Order → Inventory
 *   orders_exchange (direct, durable)
 *     └─ order.created → orders_queue (durable, DLX: orders_dlx)
 *   orders_retry_exchange (direct, durable)
 *     └─ order.created → orders_retry_queue (durable, TTL: 60s max, DLX: orders_exchange)
 *   orders_dlx (direct, durable)
 *     └─ order.created → orders_dlq (durable)
 *
 * Direction 2: Inventory → Order
 *   inventory_events_exchange (direct, durable)
 *     ├─ inventory.reserved → inventory_results_queue (durable, DLX: inventory_events_dlx)
 *     └─ inventory.rejected → inventory_results_queue (durable, DLX: inventory_events_dlx)
 *   inventory_retry_exchange (direct, durable)
 *     ├─ inventory.reserved → inventory_retry_queue (durable, TTL: 60s max, DLX: inventory_events_exchange)
 *     └─ inventory.rejected → inventory_retry_queue (durable, TTL: 60s max, DLX: inventory_events_exchange)
 *   inventory_events_dlx (direct, durable)
 *     ├─ inventory.reserved → inventory_events_dlq (durable)
 *     └─ inventory.rejected → inventory_events_dlq (durable)
 */
class SetupRabbitMQCommand extends Command
{
    protected $signature = 'rabbitmq:setup';

    protected $description = 'Declare the complete RabbitMQ topology (exchanges, queues, retry queues, DLX/DLQ)';

    public function handle(): int
    {
        $this->info('🐰 Setting up RabbitMQ topology...');
        $this->newLine();

        $connection = RabbitMQConnection::fromConfig();

        try {
            $channel = $connection->get()->channel();

            // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
            // Direction 1: Order Service → Inventory Service
            // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
            $this->info('📦 Direction 1: Order → Inventory');

            // 1a. Dead Letter Exchange & Queue
            $channel->exchange_declare('orders_dlx', 'direct', false, true, false);
            $this->line('  ✅ Exchange: orders_dlx (direct, durable)');

            $channel->queue_declare('orders_dlq', false, true, false, false);
            $this->line('  ✅ Queue: orders_dlq (durable)');

            $channel->queue_bind('orders_dlq', 'orders_dlx', 'order.created');
            $this->line('  ✅ Binding: orders_dlx → orders_dlq (key: order.created)');

            // 1b. Main Exchange & Queue
            $channel->exchange_declare('orders_exchange', 'direct', false, true, false);
            $this->line('  ✅ Exchange: orders_exchange (direct, durable)');

            $channel->queue_declare(
                queue:       'orders_queue',
                passive:     false,
                durable:     true,
                exclusive:   false,
                auto_delete: false,
                arguments:   new \PhpAmqpLib\Wire\AMQPTable([
                    'x-dead-letter-exchange'    => 'orders_dlx',
                    'x-dead-letter-routing-key' => 'order.created',
                ]),
            );
            $this->line('  ✅ Queue: orders_queue (durable, DLX: orders_dlx)');

            $channel->queue_bind('orders_queue', 'orders_exchange', 'order.created');
            $this->line('  ✅ Binding: orders_exchange → orders_queue (key: order.created)');

            // 1c. Retry Exchange & TTL Retry Queue (dead-letters back to orders_exchange)
            $channel->exchange_declare('orders_retry_exchange', 'direct', false, true, false);
            $this->line('  ✅ Exchange: orders_retry_exchange (direct, durable)');

            $channel->queue_declare(
                queue:       'orders_retry_queue',
                passive:     false,
                durable:     true,
                exclusive:   false,
                auto_delete: false,
                arguments:   new \PhpAmqpLib\Wire\AMQPTable([
                    'x-dead-letter-exchange' => 'orders_exchange',
                    'x-message-ttl'          => 60000,
                ]),
            );
            $this->line('  ✅ Queue: orders_retry_queue (durable, DLX → orders_exchange)');

            $channel->queue_bind('orders_retry_queue', 'orders_retry_exchange', 'order.created');
            $this->line('  ✅ Binding: orders_retry_exchange → orders_retry_queue (key: order.created)');

            $this->newLine();

            // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
            // Direction 2: Inventory Service → Order Service
            // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
            $this->info('📦 Direction 2: Inventory → Order');

            // 2a. Dead Letter Exchange & Queue
            $channel->exchange_declare('inventory_events_dlx', 'direct', false, true, false);
            $this->line('  ✅ Exchange: inventory_events_dlx (direct, durable)');

            $channel->queue_declare('inventory_events_dlq', false, true, false, false);
            $this->line('  ✅ Queue: inventory_events_dlq (durable)');

            $channel->queue_bind('inventory_events_dlq', 'inventory_events_dlx', 'inventory.reserved');
            $this->line('  ✅ Binding: inventory_events_dlx → inventory_events_dlq (key: inventory.reserved)');

            $channel->queue_bind('inventory_events_dlq', 'inventory_events_dlx', 'inventory.rejected');
            $this->line('  ✅ Binding: inventory_events_dlx → inventory_events_dlq (key: inventory.rejected)');

            // 2b. Main Exchange & Queue
            $channel->exchange_declare('inventory_events_exchange', 'direct', false, true, false);
            $this->line('  ✅ Exchange: inventory_events_exchange (direct, durable)');

            $channel->queue_declare(
                queue:       'inventory_results_queue',
                passive:     false,
                durable:     true,
                exclusive:   false,
                auto_delete: false,
                arguments:   new \PhpAmqpLib\Wire\AMQPTable([
                    'x-dead-letter-exchange' => 'inventory_events_dlx',
                ]),
            );
            $this->line('  ✅ Queue: inventory_results_queue (durable, DLX: inventory_events_dlx)');

            $channel->queue_bind('inventory_results_queue', 'inventory_events_exchange', 'inventory.reserved');
            $this->line('  ✅ Binding: inventory_events_exchange → inventory_results_queue (key: inventory.reserved)');

            $channel->queue_bind('inventory_results_queue', 'inventory_events_exchange', 'inventory.rejected');
            $this->line('  ✅ Binding: inventory_events_exchange → inventory_results_queue (key: inventory.rejected)');

            // 2c. Retry Exchange & TTL Retry Queue (dead-letters back preserving routing key)
            $channel->exchange_declare('inventory_retry_exchange', 'direct', false, true, false);
            $this->line('  ✅ Exchange: inventory_retry_exchange (direct, durable)');

            $channel->queue_declare(
                queue:       'inventory_retry_queue',
                passive:     false,
                durable:     true,
                exclusive:   false,
                auto_delete: false,
                arguments:   new \PhpAmqpLib\Wire\AMQPTable([
                    'x-dead-letter-exchange' => 'inventory_events_exchange',
                    'x-message-ttl'          => 60000,
                ]),
            );
            $this->line('  ✅ Queue: inventory_retry_queue (durable, DLX → inventory_events_exchange)');

            $channel->queue_bind('inventory_retry_queue', 'inventory_retry_exchange', 'inventory.reserved');
            $this->line('  ✅ Binding: inventory_retry_exchange → inventory_retry_queue (key: inventory.reserved)');

            $channel->queue_bind('inventory_retry_queue', 'inventory_retry_exchange', 'inventory.rejected');
            $this->line('  ✅ Binding: inventory_retry_exchange → inventory_retry_queue (key: inventory.rejected)');

            // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
            // Summary
            // ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
            $this->newLine();
            $this->info('━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━');
            $this->info('📊 Topology Summary');
            $this->info('━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━');
            $this->table(
                ['Type', 'Name', 'Details'],
                [
                    ['Exchange', 'orders_exchange', 'direct, durable'],
                    ['Exchange', 'orders_retry_exchange', 'direct, durable (Delayed Retry)'],
                    ['Exchange', 'orders_dlx', 'direct, durable (Dead Letter)'],
                    ['Exchange', 'inventory_events_exchange', 'direct, durable'],
                    ['Exchange', 'inventory_retry_exchange', 'direct, durable (Delayed Retry)'],
                    ['Exchange', 'inventory_events_dlx', 'direct, durable (Dead Letter)'],
                    ['Queue', 'orders_queue', 'durable, DLX → orders_dlx'],
                    ['Queue', 'orders_retry_queue', 'durable, TTL → orders_exchange'],
                    ['Queue', 'orders_dlq', 'durable (Dead Letter Queue)'],
                    ['Queue', 'inventory_results_queue', 'durable, DLX → inventory_events_dlx'],
                    ['Queue', 'inventory_retry_queue', 'durable, TTL → inventory_events_exchange'],
                    ['Queue', 'inventory_events_dlq', 'durable (Dead Letter Queue)'],
                ],
            );

            $channel->close();
            $connection->disconnect();

            $this->newLine();
            $this->info('🎉 RabbitMQ topology setup complete!');
            $this->line('  View in Management UI: http://localhost:15672');

            return self::SUCCESS;

        } catch (\Throwable $e) {
            $this->error("❌ Failed to set up topology: {$e->getMessage()}");
            $connection->disconnect();

            return self::FAILURE;
        }
    }
}
