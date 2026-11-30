<?php

namespace Tests\Feature\Infrastructure\Messaging;

use App\Application\Commands\ReserveStock\ReserveStockHandler;
use App\Domain\Inventory\Models\Inventory;
use App\Infrastructure\Messaging\OrderCreatedConsumer;
use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Persistence\EventIdempotency;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Redis;
use Tests\TestCase;

/**
 * Tests for OrderCreatedConsumer payload validation, CQRS delegation,
 * and ACK/NACK return semantics.
 */
class OrderCreatedConsumerTest extends TestCase
{
    use RefreshDatabase;

    private OrderCreatedConsumer $consumer;

    /** @var string[] */
    private array $eventIds = [];

    protected function setUp(): void
    {
        parent::setUp();

        $handler = new ReserveStockHandler(new EventIdempotency('inventory-svc-test'));
        $this->consumer = new OrderCreatedConsumer(RabbitMQConnection::fromConfig(), $handler);
    }

    protected function tearDown(): void
    {
        foreach ($this->eventIds as $eventId) {
            try {
                Redis::del("inventory-svc-test:processed:{$eventId}");
            } catch (\Throwable) {
            }
        }

        parent::tearDown();
    }

    public function test_valid_order_created_event_reserves_stock_and_returns_true(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);
        $eventId = 'evt_ord_crt_100_' . uniqid();
        $this->eventIds[] = $eventId;

        $ack = $this->consumer->processPayload([
            'event_id'    => $eventId,
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'   => 100,
                'product_id' => 50,
                'quantity'   => 3,
            ],
        ]);

        $this->assertTrue($ack);
        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 97]);
        $this->assertDatabaseHas('outbox_messages', ['event_name' => 'inventory.reserved']);
    }

    public function test_insufficient_stock_event_writes_rejected_outbox_and_still_returns_true_for_ack(): void
    {
        Inventory::create(['product_id' => 52, 'available_quantity' => 0]);
        $eventId = 'evt_ord_crt_101_' . uniqid();
        $this->eventIds[] = $eventId;

        $ack = $this->consumer->processPayload([
            'event_id'    => $eventId,
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'   => 101,
                'product_id' => 52,
                'quantity'   => 2,
            ],
        ]);

        // Business rejection is a completed outcome — MUST ACK, never send to DLQ
        $this->assertTrue($ack);
        $this->assertDatabaseHas('outbox_messages', ['event_name' => 'inventory.rejected']);
        $this->assertDatabaseHas('processed_messages', ['event_id' => $eventId]);
    }

    public function test_duplicate_event_acknowledges_without_double_decrement(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);
        $eventId = 'evt_ord_crt_102_' . uniqid();
        $this->eventIds[] = $eventId;

        $payload = [
            'event_id' => $eventId,
            'event'    => 'order.created',
            'version'  => 1,
            'data'     => ['order_id' => 102, 'product_id' => 50, 'quantity' => 10],
        ];

        $this->assertTrue($this->consumer->processPayload($payload));
        $this->assertTrue($this->consumer->processPayload($payload));

        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 90]);
        $this->assertDatabaseCount('outbox_messages', 1);
    }

    /**
     * Invalid payloads must return false so RabbitMQConsumer sends NACK(requeue=false) → DLQ.
     */
    public function test_invalid_payloads_return_false_without_side_effects(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        $invalidPayloads = [
            [],
            ['event' => 'order.created', 'version' => 1, 'data' => ['order_id' => 1, 'product_id' => 50, 'quantity' => 1]], // missing event_id
            ['event_id' => 'e1', 'event' => 'wrong.event', 'version' => 1, 'data' => ['order_id' => 1, 'product_id' => 50, 'quantity' => 1]],
            ['event_id' => 'e2', 'event' => 'order.created', 'version' => 1, 'data' => ['product_id' => 50, 'quantity' => 1]], // missing order_id
            ['event_id' => 'e3', 'event' => 'order.created', 'version' => 1, 'data' => ['order_id' => 1, 'product_id' => 50, 'quantity' => 0]], // quantity=0
            ['event_id' => 'e4', 'event' => 'order.created', 'version' => 1, 'data' => ['order_id' => true, 'product_id' => 50, 'quantity' => 1]], // bool instead of int
        ];

        foreach ($invalidPayloads as $payload) {
            $this->assertFalse($this->consumer->processPayload($payload));
        }

        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 100]);
        $this->assertDatabaseCount('processed_messages', 0);
        $this->assertDatabaseCount('outbox_messages', 0);
    }
}
