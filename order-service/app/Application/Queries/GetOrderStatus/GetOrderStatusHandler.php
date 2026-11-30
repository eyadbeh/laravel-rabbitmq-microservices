<?php

namespace App\Application\Queries\GetOrderStatus;

use App\Domain\Orders\Enums\OrderStatus;
use App\Domain\Orders\Models\Order;

/**
 * Retrieves only the current status of an order.
 *
 * Returns a lightweight result — useful for polling the async workflow outcome.
 */
class GetOrderStatusHandler
{
    /**
     * @return array{order_id: int, status: string}
     */
    public function handle(GetOrderStatusQuery $query): array
    {
        $order = Order::findOrFail($query->orderId);

        return [
            'order_id' => $order->id,
            'status' => $order->status->value,
        ];
    }
}
