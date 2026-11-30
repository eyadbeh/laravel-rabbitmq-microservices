<?php

namespace App\Application\Queries\GetOrderStatus;

/**
 * Query: "Please retrieve this order's current status."
 */
readonly class GetOrderStatusQuery
{
    public function __construct(
        public int $orderId,
    ) {}
}
