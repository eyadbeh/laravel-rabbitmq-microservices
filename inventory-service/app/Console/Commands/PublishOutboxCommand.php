<?php

namespace App\Console\Commands;

use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Messaging\RabbitMQPublisher;
use App\Infrastructure\Persistence\OutboxMessage;
use Illuminate\Console\Command;

/**
 * Background process that publishes pending inventory outbox messages to RabbitMQ.
 *
 * Picks up unpublished InventoryReserved / InventoryRejected records,
 * publishes them to `inventory_events_exchange` with Publisher Confirms
 * and mandatory routing, and marks each record published only after
 * broker confirmation.
 *
 * Usage:
 *   php artisan outbox:publish
 *   php artisan outbox:publish --daemon
 *   php artisan outbox:publish --limit=50
 */
class PublishOutboxCommand extends Command
{
    protected $signature = 'outbox:publish
        {--daemon : Keep running and poll for new messages}
        {--limit=100 : Maximum number of messages to publish per batch}
        {--poll-interval=2 : Seconds between polls in daemon mode}';

    protected $description = 'Publish pending inventory outbox messages to RabbitMQ';

    public function handle(): int
    {
        $isDaemon     = (bool) $this->option('daemon');
        $limit        = (int) $this->option('limit');
        $pollInterval = (int) $this->option('poll-interval');

        $connection = RabbitMQConnection::fromConfig();
        $publisher  = new RabbitMQPublisher($connection);

        $this->info('📤 Inventory Outbox Publisher started');

        try {
            do {
                $published = $this->publishBatch($publisher, $limit);

                if ($published > 0) {
                    $this->line("  ✅ Published {$published} message(s)");
                }

                if ($isDaemon && $published === 0) {
                    sleep($pollInterval);
                }
            } while ($isDaemon);

            $publisher->close();
            $connection->disconnect();

            $this->info('📤 Inventory Outbox Publisher finished');

            return self::SUCCESS;
        } catch (\Throwable $e) {
            $this->error("❌ Outbox Publisher error: {$e->getMessage()}");
            $publisher->close();
            $connection->disconnect();

            return self::FAILURE;
        }
    }

    private function publishBatch(RabbitMQPublisher $publisher, int $limit): int
    {
        $messages = OutboxMessage::pending()->limit($limit)->get();

        if ($messages->isEmpty()) {
            return 0;
        }

        $published = 0;

        foreach ($messages as $message) {
            try {
                $publisher->publish(
                    exchange:   $message->exchange,
                    routingKey: $message->routing_key,
                    payload:    $message->payload,
                );

                $message->markPublished();
                $published++;

                $this->line("  → Published: {$message->event_id} ({$message->event_name})");
            } catch (\Throwable $e) {
                $message->recordFailure($e->getMessage());

                $this->warn("  ⚠ Failed: {$message->event_id} — {$e->getMessage()}");
            }
        }

        return $published;
    }
}
