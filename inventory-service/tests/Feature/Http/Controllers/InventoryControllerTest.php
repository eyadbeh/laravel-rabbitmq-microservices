<?php

namespace Tests\Feature\Http\Controllers;

use App\Domain\Inventory\Models\Inventory;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Tests\TestCase;

/**
 * Feature tests for InventoryController API endpoint.
 */
class InventoryControllerTest extends TestCase
{
    use RefreshDatabase;

    public function test_show_returns_product_stock(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        $response = $this->getJson('/api/inventory/50');

        $response->assertStatus(200)
                 ->assertExactJson([
                     'product_id'         => 50,
                     'available_quantity' => 100,
                 ]);
    }

    public function test_show_returns_404_when_product_not_found(): void
    {
        $response = $this->getJson('/api/inventory/99999');

        $response->assertStatus(404);
    }

    public function test_show_returns_404_for_non_numeric_product_id(): void
    {
        $response = $this->getJson('/api/inventory/invalid');

        $response->assertStatus(404);
    }

    public function test_show_does_not_mutate_inventory_or_outbox(): void
    {
        Inventory::create(['product_id' => 51, 'available_quantity' => 50]);

        $this->getJson('/api/inventory/51')->assertStatus(200);
        $this->getJson('/api/inventory/51')->assertStatus(200);

        $this->assertDatabaseHas('inventories', [
            'product_id'         => 51,
            'available_quantity' => 50,
        ]);
        $this->assertDatabaseCount('outbox_messages', 0);
        $this->assertDatabaseCount('processed_messages', 0);
    }
}
