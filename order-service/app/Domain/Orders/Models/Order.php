<?php

namespace App\Domain\Orders\Models;

use App\Domain\Orders\Enums\OrderStatus;
use Illuminate\Database\Eloquent\Model;

/**
 * Order model — owned exclusively by order-service.
 *
 * Migrations and full model configuration will be completed in Phase 3.
 */
class Order extends Model
{
    protected $guarded = [];

    protected function casts(): array
    {
        return [
            'status' => OrderStatus::class,
            'product_id' => 'integer',
            'quantity' => 'integer',
        ];
    }

    /**
     * Check whether the order can transition to the given status.
     */
    public function canTransitionTo(OrderStatus $target): bool
    {
        return $this->status->canTransitionTo($target);
    }
}
