<?php

namespace Database\Seeders;

use App\Domain\Inventory\Models\Inventory;
use Illuminate\Database\Seeder;

class InventorySeeder extends Seeder
{
    public function run(): void
    {
        $products = [
            ['product_id' => 50, 'available_quantity' => 100],
            ['product_id' => 51, 'available_quantity' => 50],
            ['product_id' => 52, 'available_quantity' => 0],   // for testing insufficient stock
        ];

        foreach ($products as $product) {
            Inventory::updateOrCreate(
                ['product_id' => $product['product_id']],
                ['available_quantity' => $product['available_quantity']],
            );
        }
    }
}
