<?php

namespace Tests\Feature\Application\Commands;

use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusCommand;
use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusHandler;
use App\Domain\Orders\Enums\OrderStatus;
use App\Domain\Orders\Models\Order;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Tests\TestCase;

class UpdateOrderStatusHandlerTest extends TestCase
{
    use RefreshDatabase;

    private UpdateOrderStatusHandler $handler;

    protected function setUp(): void
    {
        parent::setUp();
        $this->handler = new UpdateOrderStatusHandler();
    }

    public function test_it_updates_pending_to_confirmed(): void
    {
        $order = Order::create([
            'product_id' => 50,
            'quantity' => 2,
            'status' => OrderStatus::Pending,
        ]);

        $command = new UpdateOrderStatusCommand(
            orderId: $order->id,
            newStatus: OrderStatus::Confirmed,
            eventId: 'evt_inv_res_test',
        );

        $result = $this->handler->handle($command);

        $this->assertSame(OrderStatus::Confirmed, $result->status);
        $this->assertDatabaseHas('orders', [
            'id' => $order->id,
            'status' => 'confirmed',
        ]);
    }

    public function test_it_updates_pending_to_rejected_with_reason(): void
    {
        $order = Order::create([
            'product_id' => 50,
            'quantity' => 200,
            'status' => OrderStatus::Pending,
        ]);

        $command = new UpdateOrderStatusCommand(
            orderId: $order->id,
            newStatus: OrderStatus::Rejected,
            eventId: 'evt_inv_rej_test',
            reason: 'insufficient_stock',
        );

        $result = $this->handler->handle($command);

        $this->assertSame(OrderStatus::Rejected, $result->status);
        $this->assertSame('insufficient_stock', $result->status_reason);
    }

    public function test_it_rejects_confirmed_to_rejected_transition(): void
    {
        $order = Order::create([
            'product_id' => 50,
            'quantity' => 2,
            'status' => OrderStatus::Confirmed,
        ]);

        $this->expectException(\DomainException::class);

        $this->handler->handle(new UpdateOrderStatusCommand(
            orderId: $order->id,
            newStatus: OrderStatus::Rejected,
            eventId: 'evt_bad_transition',
        ));
    }

    public function test_it_rejects_rejected_to_confirmed_transition(): void
    {
        $order = Order::create([
            'product_id' => 50,
            'quantity' => 2,
            'status' => OrderStatus::Rejected,
        ]);

        $this->expectException(\DomainException::class);

        $this->handler->handle(new UpdateOrderStatusCommand(
            orderId: $order->id,
            newStatus: OrderStatus::Confirmed,
            eventId: 'evt_bad_transition',
        ));
    }

    public function test_it_throws_when_order_not_found(): void
    {
        $this->expectException(\Illuminate\Database\Eloquent\ModelNotFoundException::class);

        $this->handler->handle(new UpdateOrderStatusCommand(
            orderId: 99999,
            newStatus: OrderStatus::Confirmed,
            eventId: 'evt_nonexistent',
        ));
    }
}
