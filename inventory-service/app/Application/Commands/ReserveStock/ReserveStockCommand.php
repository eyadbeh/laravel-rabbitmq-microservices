<?php

namespace App\Application\Commands\ReserveStock;

/**
 * Command: "Please reserve stock for this order."
 *
 * Triggered when an OrderCreated event is consumed from RabbitMQ.
 * The eventId is the ID of the incoming OrderCreated event.
 * The correlationId links this operation back to the original event for tracing.
 */
readonly class ReserveStockCommand
{
    public function __construct(
        public int $orderId,
        public int $productId,
        public int $quantity,
        public string $eventId,
        public string $correlationId,
    ) {}
}
