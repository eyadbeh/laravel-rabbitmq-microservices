<?php

namespace Tests\Unit\Application\Queries;

use App\Application\Queries\GetOrderById\GetOrderByIdQuery;
use App\Application\Queries\GetOrderStatus\GetOrderStatusQuery;
use App\Application\Queries\GetOrdersList\GetOrdersListQuery;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

class OrderQueriesTest extends TestCase
{
    #[Test]
    public function get_order_by_id_query_carries_order_id(): void
    {
        $query = new GetOrderByIdQuery(orderId: 42);

        $this->assertSame(42, $query->orderId);
    }

    #[Test]
    public function get_order_status_query_carries_order_id(): void
    {
        $query = new GetOrderStatusQuery(orderId: 99);

        $this->assertSame(99, $query->orderId);
    }

    #[Test]
    public function get_orders_list_query_has_default_pagination(): void
    {
        $query = new GetOrdersListQuery();

        $this->assertSame(1, $query->page);
        $this->assertSame(15, $query->perPage);
    }

    #[Test]
    public function get_orders_list_query_accepts_custom_pagination(): void
    {
        $query = new GetOrdersListQuery(page: 3, perPage: 25);

        $this->assertSame(3, $query->page);
        $this->assertSame(25, $query->perPage);
    }

    #[Test]
    public function all_query_dtos_are_readonly(): void
    {
        $classes = [
            GetOrderByIdQuery::class,
            GetOrderStatusQuery::class,
            GetOrdersListQuery::class,
        ];

        foreach ($classes as $class) {
            $reflection = new \ReflectionClass($class);
            $this->assertTrue(
                $reflection->isReadOnly(),
                "{$class} should be readonly"
            );
        }
    }
}
