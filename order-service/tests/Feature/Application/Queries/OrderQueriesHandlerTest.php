<?php

namespace Tests\Feature\Application\Queries;

use App\Application\Commands\CreateOrder\CreateOrderCommand;
use App\Application\Commands\CreateOrder\CreateOrderHandler;
use App\Application\Queries\GetOrderById\GetOrderByIdHandler;
use App\Application\Queries\GetOrderById\GetOrderByIdQuery;
use App\Application\Queries\GetOrderStatus\GetOrderStatusHandler;
use App\Application\Queries\GetOrderStatus\GetOrderStatusQuery;
use App\Application\Queries\GetOrdersList\GetOrdersListHandler;
use App\Application\Queries\GetOrdersList\GetOrdersListQuery;
use App\Domain\Orders\Enums\OrderStatus;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Tests\TestCase;

class OrderQueriesHandlerTest extends TestCase
{
    use RefreshDatabase;

    public function test_get_order_by_id_returns_the_order(): void
    {
        $order = (new CreateOrderHandler())->handle(
            new CreateOrderCommand(productId: 50, quantity: 2)
        );

        $result = (new GetOrderByIdHandler())->handle(
            new GetOrderByIdQuery(orderId: $order->id)
        );

        $this->assertSame($order->id, $result->id);
        $this->assertSame(50, $result->product_id);
        $this->assertSame(2, $result->quantity);
        $this->assertSame(OrderStatus::Pending, $result->status);
    }

    public function test_get_order_by_id_throws_when_not_found(): void
    {
        $this->expectException(\Illuminate\Database\Eloquent\ModelNotFoundException::class);

        (new GetOrderByIdHandler())->handle(new GetOrderByIdQuery(orderId: 99999));
    }

    public function test_get_order_status_returns_id_and_status(): void
    {
        $order = (new CreateOrderHandler())->handle(
            new CreateOrderCommand(productId: 51, quantity: 1)
        );

        $result = (new GetOrderStatusHandler())->handle(
            new GetOrderStatusQuery(orderId: $order->id)
        );

        $this->assertSame($order->id, $result['order_id']);
        $this->assertSame('pending', $result['status']);
    }

    public function test_get_orders_list_returns_paginated_results(): void
    {
        for ($i = 0; $i < 3; $i++) {
            (new CreateOrderHandler())->handle(
                new CreateOrderCommand(productId: 50 + $i, quantity: $i + 1)
            );
        }

        $result = (new GetOrdersListHandler())->handle(
            new GetOrdersListQuery(page: 1, perPage: 2)
        );

        $this->assertSame(2, $result->count());
        $this->assertSame(3, $result->total());
    }

    public function test_queries_do_not_modify_database(): void
    {
        $order = (new CreateOrderHandler())->handle(
            new CreateOrderCommand(productId: 50, quantity: 5)
        );

        // Run multiple queries
        (new GetOrderByIdHandler())->handle(new GetOrderByIdQuery(orderId: $order->id));
        (new GetOrderStatusHandler())->handle(new GetOrderStatusQuery(orderId: $order->id));
        (new GetOrdersListHandler())->handle(new GetOrdersListQuery());

        // Database must remain unchanged
        $this->assertDatabaseCount('orders', 1);
        $this->assertDatabaseHas('orders', [
            'id' => $order->id,
            'product_id' => 50,
            'quantity' => 5,
            'status' => 'pending',
        ]);
    }
}
