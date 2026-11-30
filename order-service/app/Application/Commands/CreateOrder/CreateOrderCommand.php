<?php

namespace App\Application\Commands\CreateOrder;

/**
 * Command: "Please create an order."
 *
 * A Command is an intention to change application state.
 * It carries the data needed for the operation but contains no business logic.
 */
readonly class CreateOrderCommand
{
    public function __construct(
        public int $productId,
        public int $quantity,
    ) {}
}
