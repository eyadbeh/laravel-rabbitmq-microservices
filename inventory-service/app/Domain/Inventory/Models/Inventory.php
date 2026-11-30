<?php

namespace App\Domain\Inventory\Models;

use Illuminate\Database\Eloquent\Model;

/**
 * Inventory model — owned exclusively by inventory-service.
 *
 * Migrations and full model configuration will be completed in Phase 3.
 */
class Inventory extends Model
{
    protected $table = 'inventories';

    protected $guarded = [];

    protected function casts(): array
    {
        return [
            'product_id' => 'integer',
            'available_quantity' => 'integer',
        ];
    }
}
