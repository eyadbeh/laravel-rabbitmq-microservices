<?php

namespace App\Console\Commands;

use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusHandler;
use App\Infrastructure\Messaging\InventoryResultConsumer;
use App\Infrastructure\Messaging\RabbitMQConnection;
use Illuminate\Console\Command;

/**
 * Independent Artisan consumer process for Order Service.
 *
 * Listens on `inventory_results_queue` for `inventory.reserved` and
 * `inventory.rejected` events, updates order status with DB + Redis
 * idempotency and state transition protection, and sends manual ACK/NACK.
 *
 * Usage:
 *   php artisan orders:consume-results
 *   php artisan orders:consume-results --max-messages=1
 */
class ConsumeInventoryResultsCommand extends Command
{
    protected $signature = 'orders:consume-results
        {--queue=inventory_results_queue : RabbitMQ queue to consume from}
        {--max-messages= : Stop after processing N messages (useful for testing)}
        {--max-retries= : Override max retry attempts on transient failure}
        {--retry-delay= : Override retry delay in milliseconds}';

    protected $description = 'Consume inventory result events from RabbitMQ and update order status';

    public function handle(UpdateOrderStatusHandler $updateOrderStatusHandler): int
    {
        $queue = (string) $this->option('queue');
        $maxMessagesOption = $this->option('max-messages');
        $maxMessages = $maxMessagesOption !== null ? (int) $maxMessagesOption : null;

        $connection = RabbitMQConnection::fromConfig();
        $consumer = new InventoryResultConsumer($connection, $updateOrderStatusHandler);

        $maxRetries = $this->option('max-retries');
        $retryDelay = $this->option('retry-delay');
        if ($maxRetries !== null || $retryDelay !== null) {
            $consumer->configureRetries(
                maxRetries:   (int) ($maxRetries ?? config('services.rabbitmq.max_retries', 3)),
                retryDelayMs: (int) ($retryDelay ?? config('services.rabbitmq.retry_delay_ms', 1000)),
            );
        }

        $this->info("📥 Order Results Consumer listening on [{$queue}]...");

        try {
            $consumer->consume(
                queue:       $queue,
                consumerTag: 'order-service-results-consumer',
                maxMessages: $maxMessages,
            );

            $consumer->close();
            $connection->disconnect();

            $this->info('📥 Order Results Consumer stopped cleanly.');

            return self::SUCCESS;
        } catch (\Throwable $e) {
            $this->error("❌ Consumer error: {$e->getMessage()}");
            $consumer->close();
            $connection->disconnect();

            return self::FAILURE;
        }
    }
}
