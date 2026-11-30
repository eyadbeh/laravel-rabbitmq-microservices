<?php

namespace Tests\Feature\Application\Commands;

use App\Application\Commands\CreateOrder\CreateOrderCommand;
use App\Application\Commands\CreateOrder\CreateOrderHandler;
use App\Domain\Orders\Enums\OrderStatus;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Tests\TestCase;

class CreateOrderHandlerTest extends TestCase
{
    use RefreshDatabase;

    private CreateOrderHandler $handler;

    protected function setUp(): void
    {
        parent::setUp();
        $this->handler = new CreateOrderHandler();
    }

    public function test_it_creates_an_order_with_pending_status(): void
    {
        $command = new CreateOrderCommand(productId: 50, quantity: 2);

        $order = $this->handler->handle($command);

        $this->assertNotNull($order->id);
        $this->assertSame(50, $order->product_id);
        $this->assertSame(2, $order->quantity);
        $this->assertSame(OrderStatus::Pending, $order->status);
        $this->assertNull($order->status_reason);
    }

    public function test_it_persists_the_order_in_database(): void
    {
        $command = new CreateOrderCommand(productId: 51, quantity: 10);

        $order = $this->handler->handle($command);

        $this->assertDatabaseHas('orders', [
            'id' => $order->id,
            'product_id' => 51,
            'quantity' => 10,
            'status' => 'pending',
        ]);
    }

    public function test_it_creates_multiple_independent_orders(): void
    {
        $order1 = $this->handler->handle(new CreateOrderCommand(productId: 50, quantity: 1));
        $order2 = $this->handler->handle(new CreateOrderCommand(productId: 51, quantity: 5));

        $this->assertNotSame($order1->id, $order2->id);
        $this->assertDatabaseCount('orders', 2);
    }

    public function test_order_starts_as_non_terminal(): void
    {
        $command = new CreateOrderCommand(productId: 50, quantity: 1);
        $order = $this->handler->handle($command);

        $this->assertFalse($order->status->isTerminal());
    }
}
