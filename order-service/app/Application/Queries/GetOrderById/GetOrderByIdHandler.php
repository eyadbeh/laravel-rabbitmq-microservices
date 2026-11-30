<?php

namespace App\Application\Queries\GetOrderById;

use App\Domain\Orders\Models\Order;

/**
 * Retrieves a single order by its ID.
 *
 * Query Handlers only read data — they must never modify business state
 * or trigger side effects like publishing events.
 */
class GetOrderByIdHandler
{
    public function handle(GetOrderByIdQuery $query): Order
    {
        return Order::findOrFail($query->orderId);
    }
}
