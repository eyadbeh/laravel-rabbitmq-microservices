<?php

namespace App\Application\Queries\GetProductStock;

use App\Domain\Inventory\Models\Inventory;

/**
 * Retrieves the current stock information for a product.
 *
 * Reads from the inventory-service database only.
 * Must never modify inventory or trigger business operations.
 */
class GetProductStockHandler
{
    /**
     * @return array{product_id: int, available_quantity: int}
     */
    public function handle(GetProductStockQuery $query): array
    {
        $inventory = Inventory::where('product_id', $query->productId)->firstOrFail();

        return [
            'product_id' => $inventory->product_id,
            'available_quantity' => $inventory->available_quantity,
        ];
    }
}
