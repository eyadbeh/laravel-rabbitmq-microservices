<?php

namespace App\Application\Queries\GetOrdersList;

/**
 * Query: "Please retrieve a list of orders."
 */
readonly class GetOrdersListQuery
{
    public function __construct(
        public int $page = 1,
        public int $perPage = 15,
    ) {}
}
