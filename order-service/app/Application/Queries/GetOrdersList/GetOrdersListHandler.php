<?php

namespace App\Application\Queries\GetOrdersList;

use App\Domain\Orders\Models\Order;
use Illuminate\Pagination\LengthAwarePaginator;

/**
 * Retrieves a paginated list of orders.
 *
 * Useful for inspecting all orders and their statuses during testing.
 */
class GetOrdersListHandler
{
    public function handle(GetOrdersListQuery $query): LengthAwarePaginator
    {
        return Order::orderByDesc('created_at')
            ->paginate(perPage: $query->perPage, page: $query->page);
    }
}
