<?php

namespace Tests\Feature\Application\Queries;

use App\Application\Queries\GetProductStock\GetProductStockHandler;
use App\Application\Queries\GetProductStock\GetProductStockQuery;
use App\Domain\Inventory\Models\Inventory;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Tests\TestCase;

class GetProductStockHandlerTest extends TestCase
{
    use RefreshDatabase;

    public function test_it_returns_product_stock(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        $result = (new GetProductStockHandler())->handle(
            new GetProductStockQuery(productId: 50)
        );

        $this->assertSame(50, $result['product_id']);
        $this->assertSame(100, $result['available_quantity']);
    }

    public function test_it_throws_when_product_not_found(): void
    {
        $this->expectException(\Illuminate\Database\Eloquent\ModelNotFoundException::class);

        (new GetProductStockHandler())->handle(
            new GetProductStockQuery(productId: 999)
        );
    }

    public function test_query_does_not_modify_inventory(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        // Run query multiple times
        (new GetProductStockHandler())->handle(new GetProductStockQuery(productId: 50));
        (new GetProductStockHandler())->handle(new GetProductStockQuery(productId: 50));

        $this->assertDatabaseHas('inventories', [
            'product_id' => 50,
            'available_quantity' => 100,
        ]);
    }
}
