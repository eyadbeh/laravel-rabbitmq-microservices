<?php

namespace Tests\Feature\Application\Commands;

use App\Application\Commands\ReserveStock\ReserveStockCommand;
use App\Application\Commands\ReserveStock\ReserveStockHandler;
use App\Domain\Inventory\Models\Inventory;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Tests\TestCase;

class ReserveStockHandlerTest extends TestCase
{
    use RefreshDatabase;

    private ReserveStockHandler $handler;

    protected function setUp(): void
    {
        parent::setUp();
        $this->handler = new ReserveStockHandler();
    }

    public function test_it_reserves_stock_successfully(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        $result = $this->handler->handle(new ReserveStockCommand(
            orderId: 1,
            productId: 50,
            quantity: 10,
            eventId: 'evt_ord_crt_1_abc',
            correlationId: 'evt_ord_crt_1_abc',
        ));

        $this->assertTrue($result['success']);
        $this->assertSame(90, $result['remaining_stock']);
        $this->assertDatabaseHas('inventories', [
            'product_id' => 50,
            'available_quantity' => 90,
        ]);
    }

    public function test_it_rejects_when_insufficient_stock(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 5]);

        $result = $this->handler->handle(new ReserveStockCommand(
            orderId: 2,
            productId: 50,
            quantity: 10,
            eventId: 'evt_ord_crt_2_abc',
            correlationId: 'evt_ord_crt_2_abc',
        ));

        $this->assertFalse($result['success']);
        $this->assertSame('insufficient_stock', $result['reason']);
        $this->assertSame(5, $result['available']);
        // Stock must remain unchanged
        $this->assertDatabaseHas('inventories', [
            'product_id' => 50,
            'available_quantity' => 5,
        ]);
    }

    public function test_it_rejects_when_product_not_found(): void
    {
        $result = $this->handler->handle(new ReserveStockCommand(
            orderId: 3,
            productId: 999,
            quantity: 1,
            eventId: 'evt_ord_crt_3_abc',
            correlationId: 'evt_ord_crt_3_abc',
        ));

        $this->assertFalse($result['success']);
        $this->assertSame('product_not_found', $result['reason']);
    }

    public function test_it_rejects_when_stock_is_zero(): void
    {
        Inventory::create(['product_id' => 52, 'available_quantity' => 0]);

        $result = $this->handler->handle(new ReserveStockCommand(
            orderId: 4,
            productId: 52,
            quantity: 1,
            eventId: 'evt_ord_crt_4_abc',
            correlationId: 'evt_ord_crt_4_abc',
        ));

        $this->assertFalse($result['success']);
        $this->assertSame('insufficient_stock', $result['reason']);
    }

    public function test_it_reserves_exact_available_quantity(): void
    {
        Inventory::create(['product_id' => 51, 'available_quantity' => 5]);

        $result = $this->handler->handle(new ReserveStockCommand(
            orderId: 5,
            productId: 51,
            quantity: 5,
            eventId: 'evt_ord_crt_5_abc',
            correlationId: 'evt_ord_crt_5_abc',
        ));

        $this->assertTrue($result['success']);
        $this->assertSame(0, $result['remaining_stock']);
        $this->assertDatabaseHas('inventories', [
            'product_id' => 51,
            'available_quantity' => 0,
        ]);
    }

    public function test_multiple_reservations_decrement_correctly(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        $this->handler->handle(new ReserveStockCommand(
            orderId: 1, productId: 50, quantity: 30,
            eventId: 'evt_1', correlationId: 'evt_1',
        ));

        $result = $this->handler->handle(new ReserveStockCommand(
            orderId: 2, productId: 50, quantity: 25,
            eventId: 'evt_2', correlationId: 'evt_2',
        ));

        $this->assertTrue($result['success']);
        $this->assertSame(45, $result['remaining_stock']);
    }
}
