<?php

namespace Tests\Unit\Application\Queries;

use App\Application\Queries\GetProductStock\GetProductStockQuery;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

class GetProductStockQueryTest extends TestCase
{
    #[Test]
    public function it_carries_product_id(): void
    {
        $query = new GetProductStockQuery(productId: 50);

        $this->assertSame(50, $query->productId);
    }

    #[Test]
    public function it_is_readonly(): void
    {
        $query = new GetProductStockQuery(productId: 1);

        $reflection = new \ReflectionClass($query);
        $this->assertTrue($reflection->isReadOnly());
    }
}
