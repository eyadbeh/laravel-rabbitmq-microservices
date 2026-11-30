<?php

namespace Tests\Feature\Console\Commands;

use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Persistence\OutboxMessage;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Tests\TestCase;

/**
 * Integration tests for the PublishOutboxCommand.
 *
 * These tests require a running RabbitMQ instance with topology set up.
 */
class PublishOutboxCommandTest extends TestCase
{
    use RefreshDatabase;

    protected function tearDown(): void
    {
        // Purge queues after tests
        try {
            $connection = RabbitMQConnection::fromConfig();
            $channel = $connection->get()->channel();
            $channel->queue_purge('orders_queue');
            $channel->close();
            $connection->disconnect();
        } catch (\Throwable) {
            // Ignore cleanup errors
        }

        parent::tearDown();
    }

    public function test_it_publishes_pending_outbox_messages(): void
    {
        // Create a pending outbox message
        OutboxMessage::create([
            'event_id'    => 'evt_outbox_test_1',
            'event_name'  => 'order.created',
            'exchange'    => 'orders_exchange',
            'routing_key' => 'order.created',
            'payload'     => [
                'event_id'    => 'evt_outbox_test_1',
                'event'       => 'order.created',
                'occurred_at' => now()->toISOString(),
                'version'     => 1,
                'data'        => ['order_id' => 1, 'product_id' => 50, 'quantity' => 2],
            ],
        ]);

        // Run the publisher
        $this->artisan('outbox:publish')
             ->assertExitCode(0);

        // Verify the outbox record is marked as published
        $outbox = OutboxMessage::first();
        $this->assertTrue($outbox->published);
        $this->assertNotNull($outbox->published_at);

        // Verify the message arrived in RabbitMQ
        $connection = RabbitMQConnection::fromConfig();
        $channel = $connection->get()->channel();
        $message = $channel->basic_get('orders_queue');

        $this->assertNotNull($message, 'Message should be in orders_queue');

        $decoded = json_decode($message->getBody(), true);
        $this->assertSame('evt_outbox_test_1', $decoded['event_id']);

        $channel->basic_ack($message->getDeliveryTag());
        $channel->close();
        $connection->disconnect();
    }

    public function test_it_does_not_republish_already_published_messages(): void
    {
        OutboxMessage::create([
            'event_id'     => 'evt_already_pub',
            'event_name'   => 'order.created',
            'exchange'     => 'orders_exchange',
            'routing_key'  => 'order.created',
            'payload'      => ['event_id' => 'evt_already_pub', 'event' => 'order.created', 'data' => []],
            'published'    => true,
            'published_at' => now(),
        ]);

        $this->artisan('outbox:publish')
             ->assertExitCode(0);

        // Queue should be empty — the already-published message should not be sent again
        $connection = RabbitMQConnection::fromConfig();
        $channel = $connection->get()->channel();
        $message = $channel->basic_get('orders_queue');

        $this->assertNull($message, 'Already-published message should not be re-sent');

        $channel->close();
        $connection->disconnect();
    }

    public function test_it_publishes_multiple_messages_in_order(): void
    {
        for ($i = 1; $i <= 3; $i++) {
            OutboxMessage::create([
                'event_id'    => "evt_multi_{$i}",
                'event_name'  => 'order.created',
                'exchange'    => 'orders_exchange',
                'routing_key' => 'order.created',
                'payload'     => [
                    'event_id' => "evt_multi_{$i}",
                    'event'    => 'order.created',
                    'data'     => ['order_id' => $i],
                ],
            ]);
        }

        $this->artisan('outbox:publish')->assertExitCode(0);

        // All 3 should be published
        $this->assertSame(3, OutboxMessage::where('published', true)->count());

        // Verify messages arrived in order
        $connection = RabbitMQConnection::fromConfig();
        $channel = $connection->get()->channel();

        for ($i = 1; $i <= 3; $i++) {
            $message = $channel->basic_get('orders_queue');
            $this->assertNotNull($message);
            $decoded = json_decode($message->getBody(), true);
            $this->assertSame("evt_multi_{$i}", $decoded['event_id']);
            $channel->basic_ack($message->getDeliveryTag());
        }

        $channel->close();
        $connection->disconnect();
    }

    public function test_it_handles_no_pending_messages_gracefully(): void
    {
        $this->artisan('outbox:publish')
             ->assertExitCode(0);
    }
}
