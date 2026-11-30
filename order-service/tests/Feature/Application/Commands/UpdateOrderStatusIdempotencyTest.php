<?php

namespace Tests\Feature\Application\Commands;

use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusCommand;
use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusHandler;
use App\Domain\Orders\Enums\OrderStatus;
use App\Domain\Orders\Models\Order;
use App\Infrastructure\Persistence\EventIdempotency;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Redis;
use Tests\TestCase;

/**
 * Tests verifying idempotency, transaction atomicity, state protection,
 * and Redis fallback in UpdateOrderStatusHandler.
 */
class UpdateOrderStatusIdempotencyTest extends TestCase
{
    use RefreshDatabase;

    private UpdateOrderStatusHandler $handler;

    /** @var string[] */
    private array $eventIds = [];

    protected function setUp(): void
    {
        parent::setUp();
        $this->handler = new UpdateOrderStatusHandler(new EventIdempotency('order-svc-test'));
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

    public function test_confirmed_update_writes_processed_message_atomically(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 2, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_res_10_' . uniqid();
        $this->eventIds[] = $eventId;

        $updated = $this->handler->handle(new UpdateOrderStatusCommand(
            orderId:   $order->id,
            newStatus: OrderStatus::Confirmed,
            eventId:   $eventId,
        ));

        $this->assertSame(OrderStatus::Confirmed, $updated->status);
        $this->assertDatabaseHas('processed_messages', [
            'event_id'   => $eventId,
            'event_name' => 'inventory.reserved',
        ]);
    }

    public function test_rejected_update_writes_processed_message_and_reason_atomically(): void
    {
        $order = Order::create(['product_id' => 52, 'quantity' => 5, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_rej_11_' . uniqid();
        $this->eventIds[] = $eventId;

        $updated = $this->handler->handle(new UpdateOrderStatusCommand(
            orderId:   $order->id,
            newStatus: OrderStatus::Rejected,
            eventId:   $eventId,
            reason:    'insufficient_stock',
        ));

        $this->assertSame(OrderStatus::Rejected, $updated->status);
        $this->assertSame('insufficient_stock', $updated->status_reason);
        $this->assertDatabaseHas('processed_messages', [
            'event_id'   => $eventId,
            'event_name' => 'inventory.rejected',
        ]);
    }

    public function test_duplicate_inventory_reserved_event_is_idempotent(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 2, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_res_dup_' . uniqid();
        $this->eventIds[] = $eventId;

        $command = new UpdateOrderStatusCommand(
            orderId:   $order->id,
            newStatus: OrderStatus::Confirmed,
            eventId:   $eventId,
        );

        $first  = $this->handler->handle($command);
        $second = $this->handler->handle($command);

        $this->assertSame(OrderStatus::Confirmed, $first->status);
        $this->assertSame(OrderStatus::Confirmed, $second->status);
        $this->assertDatabaseCount('processed_messages', 1);
    }

    public function test_duplicate_inventory_rejected_event_is_idempotent(): void
    {
        $order = Order::create(['product_id' => 52, 'quantity' => 5, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_rej_dup_' . uniqid();
        $this->eventIds[] = $eventId;

        $command = new UpdateOrderStatusCommand(
            orderId:   $order->id,
            newStatus: OrderStatus::Rejected,
            eventId:   $eventId,
            reason:    'insufficient_stock',
        );

        $first  = $this->handler->handle($command);
        $second = $this->handler->handle($command);

        $this->assertSame(OrderStatus::Rejected, $first->status);
        $this->assertSame(OrderStatus::Rejected, $second->status);
        $this->assertSame('insufficient_stock', $second->status_reason);
        $this->assertDatabaseCount('processed_messages', 1);
    }

    public function test_invalid_transition_rolls_back_processed_message_record(): void
    {
        $order = Order::create([
            'product_id'    => 52,
            'quantity'      => 5,
            'status'        => OrderStatus::Rejected,
            'status_reason' => 'insufficient_stock',
        ]);
        $eventId = 'evt_unrelated_' . uniqid();

        try {
            $this->handler->handle(new UpdateOrderStatusCommand(
                orderId:   $order->id,
                newStatus: OrderStatus::Confirmed,
                eventId:   $eventId,
            ));

            $this->fail('Expected DomainException was not thrown');
        } catch (\DomainException $e) {
            $this->assertStringContainsString('Cannot transition', $e->getMessage());
        }

        // Order stays Rejected, and the failing event must NOT be marked processed
        $this->assertDatabaseHas('orders', [
            'id'            => $order->id,
            'status'        => 'rejected',
            'status_reason' => 'insufficient_stock',
        ]);
        $this->assertDatabaseCount('processed_messages', 0);
    }

    public function test_duplicate_detected_via_db_when_redis_is_unavailable(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 1, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_res_noredis_' . uniqid();

        $command = new UpdateOrderStatusCommand(
            orderId:   $order->id,
            newStatus: OrderStatus::Confirmed,
            eventId:   $eventId,
        );

        Redis::shouldReceive('exists')->twice()->andThrow(new \RuntimeException('Redis down'));
        Redis::shouldReceive('setex')->twice()->andThrow(new \RuntimeException('Redis down'));

        $first  = $this->handler->handle($command);
        $second = $this->handler->handle($command);

        $this->assertSame(OrderStatus::Confirmed, $first->status);
        $this->assertSame(OrderStatus::Confirmed, $second->status);
        $this->assertDatabaseCount('processed_messages', 1);
    }

    public function test_failure_during_order_update_rolls_back_processed_message(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 1, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_fail_tx_' . uniqid();

        Order::updating(function () {
            throw new \RuntimeException('Simulated DB update error');
        });

        try {
            $this->handler->handle(new UpdateOrderStatusCommand(
                orderId:   $order->id,
                newStatus: OrderStatus::Confirmed,
                eventId:   $eventId,
            ));

            $this->fail('Expected RuntimeException was not thrown');
        } catch (\RuntimeException $e) {
            $this->assertSame('Simulated DB update error', $e->getMessage());
        } finally {
            Order::flushEventListeners();
        }

        $this->assertDatabaseHas('orders', ['id' => $order->id, 'status' => 'pending']);
        $this->assertDatabaseCount('processed_messages', 0);
    }
}
