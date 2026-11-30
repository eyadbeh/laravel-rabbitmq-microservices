<?php

namespace App\Application\Queries\GetProductStock;

/**
 * Query: "Please retrieve the current stock for this product."
 */
readonly class GetProductStockQuery
{
    public function __construct(
        public int $productId,
    ) {}
}
