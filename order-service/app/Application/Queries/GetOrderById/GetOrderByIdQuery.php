<?php

namespace App\Application\Queries\GetOrderById;

/**
 * Query: "Please retrieve this order's full details."
 *
 * A Query retrieves information without changing application state.
 */
readonly class GetOrderByIdQuery
{
    public function __construct(
        public int $orderId,
    ) {}
}
