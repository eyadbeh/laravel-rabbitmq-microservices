<?php

namespace App\Console\Commands;

use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Messaging\RabbitMQPublisher;
use App\Infrastructure\Persistence\OutboxMessage;
use Illuminate\Console\Command;

/**
 * Background process that publishes pending outbox messages to RabbitMQ.
 *
 * How it works:
 * 1. Polls the outbox_messages table for unpublished records.
 * 2. Publishes each message to RabbitMQ using the specified exchange/routing_key.
 * 3. Uses Publisher Confirms — only marks as published after broker confirmation.
 * 4. Safe to retry — the event_id is stable (never changes on retry).
 * 5. Records failures with error details for debugging.
 *
 * Usage:
 *   php artisan outbox:publish              # One-time run
 *   php artisan outbox:publish --daemon     # Continuous polling
 *   php artisan outbox:publish --limit=50   # Process up to 50 messages
 */
class PublishOutboxCommand extends Command
{
    protected $signature = 'outbox:publish
        {--daemon : Keep running and poll for new messages}
        {--limit=100 : Maximum number of messages to publish per batch}
        {--poll-interval=2 : Seconds between polls in daemon mode}';

    protected $description = 'Publish pending outbox messages to RabbitMQ';

    public function handle(): int
    {
        $isDaemon      = $this->option('daemon');
        $limit         = (int) $this->option('limit');
        $pollInterval  = (int) $this->option('poll-interval');

        $connection = RabbitMQConnection::fromConfig();
        $publisher  = new RabbitMQPublisher($connection);

        $this->info('📤 Outbox Publisher started');

        try {
            do {
                $published = $this->publishBatch($publisher, $limit);

                if ($published > 0) {
                    $this->line("  ✅ Published {$published} message(s)");
                }

                if ($isDaemon) {
                    if ($published === 0) {
                        // No messages — wait before polling again
                        sleep($pollInterval);
                    }
                    // If we published messages, immediately check for more
                }
            } while ($isDaemon);

            $publisher->close();
            $connection->disconnect();

            $this->info('📤 Outbox Publisher finished');

            return self::SUCCESS;

        } catch (\Throwable $e) {
            $this->error("❌ Outbox Publisher error: {$e->getMessage()}");
            $publisher->close();
            $connection->disconnect();

            return self::FAILURE;
        }
    }

    /**
     * Publish a batch of pending outbox messages.
     *
     * @return int Number of messages published
     */
    private function publishBatch(RabbitMQPublisher $publisher, int $limit): int
    {
        $messages = OutboxMessage::pending()->limit($limit)->get();

        if ($messages->isEmpty()) {
            return 0;
        }

        $published = 0;

        foreach ($messages as $message) {
            try {
                // Publish with Publisher Confirms
                $publisher->publish(
                    exchange:   $message->exchange,
                    routingKey: $message->routing_key,
                    payload:    $message->payload,
                );

                // Only mark as published AFTER broker confirmation
                $message->markPublished();
                $published++;

                $this->line("  → Published: {$message->event_id} ({$message->event_name})");

            } catch (\Throwable $e) {
                // Record the failure — the message stays unpublished
                // and will be retried on the next run
                $message->recordFailure($e->getMessage());

                $this->warn("  ⚠ Failed: {$message->event_id} — {$e->getMessage()}");
            }
        }

        return $published;
    }
}
