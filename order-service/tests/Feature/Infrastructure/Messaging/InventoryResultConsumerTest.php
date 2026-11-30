<?php

namespace Tests\Feature\Infrastructure\Messaging;

use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusHandler;
use App\Domain\Orders\Enums\OrderStatus;
use App\Domain\Orders\Models\Order;
use App\Infrastructure\Messaging\InventoryResultConsumer;
use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Persistence\EventIdempotency;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Redis;
use Tests\TestCase;

/**
 * Tests for InventoryResultConsumer payload validation, CQRS delegation,
 * state transition safety, and ACK/NACK return semantics.
 */
class InventoryResultConsumerTest extends TestCase
{
    use RefreshDatabase;

    private InventoryResultConsumer $consumer;

    /** @var string[] */
    private array $eventIds = [];

    protected function setUp(): void
    {
        parent::setUp();

        $handler = new UpdateOrderStatusHandler(new EventIdempotency('order-svc-test'));
        $this->consumer = new InventoryResultConsumer(RabbitMQConnection::fromConfig(), $handler);
    }

    protected function tearDown(): void
    {
        foreach ($this->eventIds as $eventId) {
            try {
                Redis::del("order-svc-test:processed:{$eventId}");
            } catch (\Throwable) {
            }
        }

        parent::tearDown();
    }

    public function test_inventory_reserved_confirms_pending_order_and_returns_true(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 2, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_res_' . $order->id . '_' . uniqid();
        $this->eventIds[] = $eventId;

        $ack = $this->consumer->processPayload([
            'event_id'       => $eventId,
            'event'          => 'inventory.reserved',
            'occurred_at'    => now()->toISOString(),
            'version'        => 1,
            'correlation_id' => 'evt_ord_crt_1_abc',
            'data'           => [
                'order_id'          => $order->id,
                'product_id'        => 50,
                'quantity_reserved' => 2,
                'remaining_stock'   => 98,
            ],
        ]);

        $this->assertTrue($ack);
        $this->assertDatabaseHas('orders', [
            'id'            => $order->id,
            'status'        => 'confirmed',
            'status_reason' => null,
        ]);
        $this->assertDatabaseHas('processed_messages', [
            'event_id'   => $eventId,
            'event_name' => 'inventory.reserved',
        ]);
    }

    public function test_inventory_rejected_rejects_pending_order_with_reason_and_returns_true(): void
    {
        $order = Order::create(['product_id' => 52, 'quantity' => 5, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_rej_' . $order->id . '_' . uniqid();
        $this->eventIds[] = $eventId;

        $ack = $this->consumer->processPayload([
            'event_id'       => $eventId,
            'event'          => 'inventory.rejected',
            'occurred_at'    => now()->toISOString(),
            'version'        => 1,
            'correlation_id' => 'evt_ord_crt_2_abc',
            'data'           => [
                'order_id'           => $order->id,
                'product_id'         => 52,
                'quantity_requested' => 5,
                'reason'             => 'insufficient_stock',
            ],
        ]);

        $this->assertTrue($ack);
        $this->assertDatabaseHas('orders', [
            'id'            => $order->id,
            'status'        => 'rejected',
            'status_reason' => 'insufficient_stock',
        ]);
        $this->assertDatabaseHas('processed_messages', [
            'event_id'   => $eventId,
            'event_name' => 'inventory.rejected',
        ]);
    }

    public function test_duplicate_result_event_acknowledges_without_reprocessing(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 2, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_res_dup_' . uniqid();
        $this->eventIds[] = $eventId;

        $payload = [
            'event_id' => $eventId,
            'event'    => 'inventory.reserved',
            'version'  => 1,
            'data'     => [
                'order_id'          => $order->id,
                'product_id'        => 50,
                'quantity_reserved' => 2,
                'remaining_stock'   => 98,
            ],
        ];

        $this->assertTrue($this->consumer->processPayload($payload));
        $this->assertTrue($this->consumer->processPayload($payload));

        $this->assertDatabaseHas('orders', ['id' => $order->id, 'status' => 'confirmed']);
        $this->assertDatabaseCount('processed_messages', 1);
    }

    public function test_invalid_payloads_return_false_without_side_effects(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 2, 'status' => OrderStatus::Pending]);

        $invalidPayloads = [
            [],
            ['event' => 'inventory.reserved', 'version' => 1, 'data' => ['order_id' => $order->id, 'product_id' => 50, 'quantity_reserved' => 2, 'remaining_stock' => 98]],
            ['event_id' => 'e1', 'event' => 'order.created', 'version' => 1, 'data' => ['order_id' => $order->id, 'product_id' => 50]],
            ['event_id' => 'e2', 'event' => 'inventory.rejected', 'version' => 1, 'data' => ['order_id' => $order->id, 'product_id' => 50, 'quantity_requested' => 2]], // missing reason
            ['event_id' => 'e3', 'event' => 'inventory.reserved', 'version' => 1, 'data' => ['order_id' => $order->id, 'product_id' => 50, 'quantity_reserved' => 0, 'remaining_stock' => 98]],
            ['event_id' => 'e4', 'event' => 'inventory.reserved', 'version' => 1, 'data' => ['order_id' => true, 'product_id' => 50, 'quantity_reserved' => 2, 'remaining_stock' => 98]],
        ];

        foreach ($invalidPayloads as $payload) {
            $this->assertFalse($this->consumer->processPayload($payload));
        }

        $this->assertDatabaseHas('orders', ['id' => $order->id, 'status' => 'pending']);
        $this->assertDatabaseCount('processed_messages', 0);
    }

    public function test_invalid_state_transition_and_missing_order_return_false_for_dlq(): void
    {
        $rejectedOrder = Order::create([
            'product_id'    => 52,
            'quantity'      => 5,
            'status'        => OrderStatus::Rejected,
            'status_reason' => 'insufficient_stock',
        ]);

        // Attempt to confirm an already-rejected order via an unrelated event
        $ackTransition = $this->consumer->processPayload([
            'event_id' => 'evt_inv_res_bad_' . uniqid(),
            'event'    => 'inventory.reserved',
            'version'  => 1,
            'data'     => [
                'order_id'          => $rejectedOrder->id,
                'product_id'        => 52,
                'quantity_reserved' => 5,
                'remaining_stock'   => 0,
            ],
        ]);

        $this->assertFalse($ackTransition);
        $this->assertDatabaseHas('orders', ['id' => $rejectedOrder->id, 'status' => 'rejected']);

        // Missing order
        $ackMissing = $this->consumer->processPayload([
            'event_id' => 'evt_inv_res_missing_' . uniqid(),
            'event'    => 'inventory.reserved',
            'version'  => 1,
            'data'     => [
                'order_id'          => 99999,
                'product_id'        => 50,
                'quantity_reserved' => 1,
                'remaining_stock'   => 99,
            ],
        ]);

        $this->assertFalse($ackMissing);
    }
}
