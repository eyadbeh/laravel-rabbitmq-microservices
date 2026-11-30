<?php

namespace App\Console\Commands;

use App\Application\Commands\ReserveStock\ReserveStockHandler;
use App\Infrastructure\Messaging\OrderCreatedConsumer;
use App\Infrastructure\Messaging\RabbitMQConnection;
use Illuminate\Console\Command;

/**
 * Independent Artisan consumer process for Inventory Service.
 *
 * Listens on `orders_queue` for `order.created` events, executes
 * `ReserveStockHandler` with DB + Redis idempotency and Transactional Outbox,
 * and sends manual AMQP ACK/NACK after DB transaction completion.
 *
 * Usage:
 *   php artisan orders:consume
 *   php artisan orders:consume --max-messages=1
 */
class ConsumeOrdersCommand extends Command
{
    protected $signature = 'orders:consume
        {--queue=orders_queue : RabbitMQ queue to consume from}
        {--max-messages= : Stop after processing N messages (useful for testing)}
        {--max-retries= : Override max retry attempts on transient failure}
        {--retry-delay= : Override retry delay in milliseconds}';

    protected $description = 'Consume order.created events from RabbitMQ and reserve inventory stock';

    public function handle(ReserveStockHandler $reserveStockHandler): int
    {
        $queue = (string) $this->option('queue');
        $maxMessagesOption = $this->option('max-messages');
        $maxMessages = $maxMessagesOption !== null ? (int) $maxMessagesOption : null;

        $connection = RabbitMQConnection::fromConfig();
        $consumer = new OrderCreatedConsumer($connection, $reserveStockHandler);

        $maxRetries = $this->option('max-retries');
        $retryDelay = $this->option('retry-delay');
        if ($maxRetries !== null || $retryDelay !== null) {
            $consumer->configureRetries(
                maxRetries:   (int) ($maxRetries ?? config('services.rabbitmq.max_retries', 3)),
                retryDelayMs: (int) ($retryDelay ?? config('services.rabbitmq.retry_delay_ms', 1000)),
            );
        }

        $this->info("📥 Inventory Orders Consumer listening on [{$queue}]...");

        try {
            $consumer->consume(
                queue:       $queue,
                consumerTag: 'inventory-service-orders-consumer',
                maxMessages: $maxMessages,
            );

            $consumer->close();
            $connection->disconnect();

            $this->info('📥 Inventory Orders Consumer stopped cleanly.');

            return self::SUCCESS;
        } catch (\Throwable $e) {
            $this->error("❌ Consumer error: {$e->getMessage()}");
            $consumer->close();
            $connection->disconnect();

            return self::FAILURE;
        }
    }
}
