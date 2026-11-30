<?php

namespace Tests\Feature\Console\Commands;

use App\Domain\Inventory\Models\Inventory;
use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Messaging\RabbitMQPublisher;
use App\Infrastructure\Persistence\OutboxMessage;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Redis;
use PhpAmqpLib\Message\AMQPMessage;
use Tests\TestCase;

/**
 * Real RabbitMQ integration tests for Inventory Service Artisan commands:
 * - `orders:consume`
 * - `outbox:publish`
 *
 * Requires running RabbitMQ (`rabbitmq:setup` already declared) and Redis.
 */
class ConsumeOrdersAndPublishOutboxTest extends TestCase
{
    use RefreshDatabase;

    private RabbitMQConnection $connection;
    private RabbitMQPublisher $publisher;

    /** @var string[] */
    private array $eventIds = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->artisan('rabbitmq:setup')->assertExitCode(0);
        $this->connection = RabbitMQConnection::fromConfig();
        $this->publisher = new RabbitMQPublisher($this->connection);
        $this->purgeQueues();
    }

    protected function tearDown(): void
    {
        $this->publisher->close();
        $this->purgeQueues();
        $this->connection->disconnect();

        foreach ($this->eventIds as $eventId) {
            try {
                Redis::del("inventory-svc:processed:{$eventId}");
            } catch (\Throwable) {
            }
        }

        parent::tearDown();
    }

    public function test_orders_consume_processes_message_and_outbox_publish_emits_reserved_event(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        $eventId = 'evt_ord_crt_201_' . uniqid();
        $this->eventIds[] = $eventId;

        $this->publisher->publish('orders_exchange', 'order.created', [
            'event_id'    => $eventId,
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'   => 201,
                'product_id' => 50,
                'quantity'   => 7,
            ],
        ]);

        // Consume 1 message from orders_queue
        $this->artisan('orders:consume --max-messages=1')
             ->assertExitCode(0);

        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 93]);
        $this->assertDatabaseHas('processed_messages', ['event_id' => $eventId]);
        $this->assertDatabaseHas('outbox_messages', [
            'event_name'  => 'inventory.reserved',
            'routing_key' => 'inventory.reserved',
            'published'   => false,
        ]);

        // Verify orders_queue is now empty (message was ACKed)
        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('orders_queue'));
        $channel->close();

        // Publish outbox event to inventory_events_exchange
        $this->artisan('outbox:publish')
             ->assertExitCode(0);

        $outbox = OutboxMessage::first();
        $this->assertTrue($outbox->published);
        $this->assertNotNull($outbox->published_at);

        // Verify InventoryReserved arrived in inventory_results_queue
        $channel = $this->connection->get()->channel();
        $resultMsg = $channel->basic_get('inventory_results_queue');
        $this->assertNotNull($resultMsg);

        $decoded = json_decode($resultMsg->getBody(), true);
        $this->assertSame('inventory.reserved', $decoded['event']);
        $this->assertSame($eventId, $decoded['correlation_id']);
        $this->assertSame(201, $decoded['data']['order_id']);
        $this->assertSame(93, $decoded['data']['remaining_stock']);

        $channel->basic_ack($resultMsg->getDeliveryTag());
        $channel->close();
    }

    public function test_orders_consume_acknowledges_duplicate_without_repeating_reservation(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        $eventId = 'evt_ord_crt_202_' . uniqid();
        $this->eventIds[] = $eventId;

        $payload = [
            'event_id'    => $eventId,
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'   => 202,
                'product_id' => 50,
                'quantity'   => 12,
            ],
        ];

        // Publish the exact same event TWICE
        $this->publisher->publish('orders_exchange', 'order.created', $payload);
        $this->publisher->publish('orders_exchange', 'order.created', $payload);

        $this->artisan('orders:consume --max-messages=2')
             ->assertExitCode(0);

        // Stock decremented ONCE (100 - 12 = 88)
        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 88]);
        $this->assertDatabaseCount('processed_messages', 1);
        $this->assertDatabaseCount('outbox_messages', 1);

        // Both messages ACKed — queue is empty
        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('orders_queue'));
        $channel->close();
    }

    public function test_malformed_json_message_routes_to_orders_dlq(): void
    {
        // Publish raw malformed JSON directly using channel
        $channel = $this->connection->get()->channel();
        $rawMsg = new AMQPMessage('{not-valid-json', [
            'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
        ]);
        $channel->basic_publish($rawMsg, 'orders_exchange', 'order.created');
        $channel->close();

        $this->artisan('orders:consume --max-messages=1')
             ->assertExitCode(0);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('orders_queue'));
        $dlqMsg = $channel->basic_get('orders_dlq');
        $this->assertNotNull($dlqMsg, 'Malformed JSON must route to orders_dlq');
        $this->assertSame('{not-valid-json', $dlqMsg->getBody());
        $channel->basic_ack($dlqMsg->getDeliveryTag());
        $channel->close();
    }

    public function test_invalid_payload_routes_to_orders_dlq(): void
    {
        $this->publisher->publish('orders_exchange', 'order.created', [
            'event_id' => 'evt_bad_' . uniqid(),
            'event'    => 'order.created',
            'version'  => 1,
            'data'     => ['order_id' => 203], // Missing product_id and quantity
        ]);

        $this->artisan('orders:consume --max-messages=1')
             ->assertExitCode(0);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('orders_queue'));
        $dlqMsg = $channel->basic_get('orders_dlq');
        $this->assertNotNull($dlqMsg, 'Invalid payload must route to orders_dlq');
        $channel->basic_ack($dlqMsg->getDeliveryTag());
        $channel->close();
    }

    private function purgeQueues(): void
    {
        try {
            $channel = $this->connection->get()->channel();
            $channel->queue_purge('orders_queue');
            $channel->queue_purge('orders_dlq');
            $channel->queue_purge('inventory_results_queue');
            $channel->queue_purge('inventory_events_dlq');
            $channel->close();
        } catch (\Throwable) {
        }
    }
}
