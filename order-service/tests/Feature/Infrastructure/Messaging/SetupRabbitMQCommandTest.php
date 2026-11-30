<?php

namespace Tests\Feature\Infrastructure\Messaging;

use App\Infrastructure\Messaging\RabbitMQConnection;
use Tests\TestCase;

/**
 * Tests for the SetupRabbitMQ Artisan command.
 *
 * Verifies that the topology is correctly declared and idempotent.
 */
class SetupRabbitMQCommandTest extends TestCase
{
    public function test_setup_command_succeeds(): void
    {
        $this->artisan('rabbitmq:setup')
            ->expectsOutputToContain('RabbitMQ topology setup complete')
            ->assertExitCode(0);
    }

    public function test_setup_command_is_idempotent(): void
    {
        // Run twice — should succeed both times without errors
        $this->artisan('rabbitmq:setup')->assertExitCode(0);
        $this->artisan('rabbitmq:setup')->assertExitCode(0);
    }

    public function test_all_queues_exist_after_setup(): void
    {
        $this->artisan('rabbitmq:setup')->assertExitCode(0);

        $connection = RabbitMQConnection::fromConfig();
        $channel = $connection->get()->channel();

        // Verify queues exist by declaring them passively
        // (passive=true throws if the queue doesn't exist)
        $expectedQueues = [
            'orders_queue',
            'orders_retry_queue',
            'orders_dlq',
            'inventory_results_queue',
            'inventory_retry_queue',
            'inventory_events_dlq',
        ];

        foreach ($expectedQueues as $queue) {
            $result = $channel->queue_declare(
                queue:   $queue,
                passive: true,
            );
            $this->assertIsArray($result, "Queue '{$queue}' should exist");
        }

        $channel->close();
        $connection->disconnect();
    }

    public function test_all_exchanges_exist_after_setup(): void
    {
        $this->artisan('rabbitmq:setup')->assertExitCode(0);

        $connection = RabbitMQConnection::fromConfig();
        $channel = $connection->get()->channel();

        $expectedExchanges = [
            'orders_exchange',
            'orders_retry_exchange',
            'orders_dlx',
            'inventory_events_exchange',
            'inventory_retry_exchange',
            'inventory_events_dlx',
        ];

        foreach ($expectedExchanges as $exchange) {
            // passive=true will throw if the exchange doesn't exist
            $channel->exchange_declare(
                exchange: $exchange,
                type:     'direct',
                passive:  true,
            );
        }

        // If we got here without exceptions, all exchanges exist
        $this->assertTrue(true);

        $channel->close();
        $connection->disconnect();
    }
}
