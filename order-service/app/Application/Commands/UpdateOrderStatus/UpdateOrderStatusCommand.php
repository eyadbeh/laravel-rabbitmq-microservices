<?php

namespace App\Application\Commands\UpdateOrderStatus;

use App\Domain\Orders\Enums\OrderStatus;

/**
 * Command: "Please update this order's status."
 *
 * Triggered when an inventory result event is consumed.
 * Carries the new status and the event context that triggered the change.
 */
readonly class UpdateOrderStatusCommand
{
    public function __construct(
        public int $orderId,
        public OrderStatus $newStatus,
        public string $eventId,
        public ?string $reason = null,
    ) {}
}
