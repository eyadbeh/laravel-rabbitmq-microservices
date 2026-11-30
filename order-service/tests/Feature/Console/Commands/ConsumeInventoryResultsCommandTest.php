<?php

namespace Tests\Feature\Console\Commands;

use App\Domain\Orders\Enums\OrderStatus;
use App\Domain\Orders\Models\Order;
use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Messaging\RabbitMQPublisher;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Redis;
use PhpAmqpLib\Message\AMQPMessage;
use Tests\TestCase;

/**
 * Real RabbitMQ integration tests for `orders:consume-results`.
 */
class ConsumeInventoryResultsCommandTest extends TestCase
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
                Redis::del("order-svc:processed:{$eventId}");
            } catch (\Throwable) {
            }
        }

        parent::tearDown();
    }

    public function test_consumes_inventory_reserved_and_confirms_order(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 2, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_res_' . $order->id . '_' . uniqid();
        $this->eventIds[] = $eventId;

        $this->publisher->publish('inventory_events_exchange', 'inventory.reserved', [
            'event_id'       => $eventId,
            'event'          => 'inventory.reserved',
            'occurred_at'    => now()->toISOString(),
            'version'        => 1,
            'correlation_id' => "evt_ord_crt_{$order->id}_abc",
            'data'           => [
                'order_id'          => $order->id,
                'product_id'        => 50,
                'quantity_reserved' => 2,
                'remaining_stock'   => 98,
            ],
        ]);

        $this->artisan('orders:consume-results --max-messages=1')
             ->assertExitCode(0);

        $this->assertDatabaseHas('orders', [
            'id'            => $order->id,
            'status'        => 'confirmed',
            'status_reason' => null,
        ]);
        $this->assertDatabaseHas('processed_messages', [
            'event_id'   => $eventId,
            'event_name' => 'inventory.reserved',
        ]);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('inventory_results_queue'));
        $channel->close();
    }

    public function test_consumes_inventory_rejected_and_rejects_order(): void
    {
        $order = Order::create(['product_id' => 52, 'quantity' => 5, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_rej_' . $order->id . '_' . uniqid();
        $this->eventIds[] = $eventId;

        $this->publisher->publish('inventory_events_exchange', 'inventory.rejected', [
            'event_id'       => $eventId,
            'event'          => 'inventory.rejected',
            'occurred_at'    => now()->toISOString(),
            'version'        => 1,
            'correlation_id' => "evt_ord_crt_{$order->id}_abc",
            'data'           => [
                'order_id'           => $order->id,
                'product_id'         => 52,
                'quantity_requested' => 5,
                'reason'             => 'insufficient_stock',
            ],
        ]);

        $this->artisan('orders:consume-results --max-messages=1')
             ->assertExitCode(0);

        $this->assertDatabaseHas('orders', [
            'id'            => $order->id,
            'status'        => 'rejected',
            'status_reason' => 'insufficient_stock',
        ]);
        $this->assertDatabaseHas('processed_messages', [
            'event_id'   => $eventId,
            'event_name' => 'inventory.rejected',
        ]);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('inventory_results_queue'));
        $channel->close();
    }

    public function test_consumes_duplicate_result_event_and_acks_both(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 3, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_res_dup_' . $order->id . '_' . uniqid();
        $this->eventIds[] = $eventId;

        $payload = [
            'event_id'    => $eventId,
            'event'       => 'inventory.reserved',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'          => $order->id,
                'product_id'        => 50,
                'quantity_reserved' => 3,
                'remaining_stock'   => 97,
            ],
        ];

        $this->publisher->publish('inventory_events_exchange', 'inventory.reserved', $payload);
        $this->publisher->publish('inventory_events_exchange', 'inventory.reserved', $payload);

        $this->artisan('orders:consume-results --max-messages=2')
             ->assertExitCode(0);

        $this->assertDatabaseHas('orders', ['id' => $order->id, 'status' => 'confirmed']);
        $this->assertDatabaseCount('processed_messages', 1);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('inventory_results_queue'));
        $channel->close();
    }

    public function test_malformed_and_invalid_messages_route_to_inventory_events_dlq(): void
    {
        $channel = $this->connection->get()->channel();
        $channel->basic_publish(
            new AMQPMessage('{broken-json', ['delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT]),
            'inventory_events_exchange',
            'inventory.reserved',
        );
        $channel->close();

        $this->publisher->publish('inventory_events_exchange', 'inventory.rejected', [
            'event_id' => 'evt_invalid_' . uniqid(),
            'event'    => 'inventory.rejected',
            'version'  => 1,
            'data'     => ['order_id' => 1], // Missing product_id, quantity_requested, reason
        ]);

        $this->artisan('orders:consume-results --max-messages=2')
             ->assertExitCode(0);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('inventory_results_queue'));

        $dlq1 = $channel->basic_get('inventory_events_dlq');
        $dlq2 = $channel->basic_get('inventory_events_dlq');
        $this->assertNotNull($dlq1);
        $this->assertNotNull($dlq2);

        $channel->basic_ack($dlq1->getDeliveryTag());
        $channel->basic_ack($dlq2->getDeliveryTag());
        $channel->close();
    }

    private function purgeQueues(): void
    {
        try {
            $channel = $this->connection->get()->channel();
            $channel->queue_purge('inventory_results_queue');
            $channel->queue_purge('inventory_events_dlq');
            $channel->close();
        } catch (\Throwable) {
        }
    }
}
