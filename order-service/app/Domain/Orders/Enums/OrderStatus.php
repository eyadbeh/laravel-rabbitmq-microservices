<?php

namespace App\Domain\Orders\Enums;

/**
 * Order lifecycle statuses.
 *
 * State transitions:
 *   pending → confirmed  (InventoryReserved received)
 *   pending → rejected   (InventoryRejected received)
 *
 * Terminal states: confirmed, rejected (no further transitions allowed).
 */
enum OrderStatus: string
{
    case Pending = 'pending';
    case Confirmed = 'confirmed';
    case Rejected = 'rejected';

    /**
     * Returns the statuses this status is allowed to transition to.
     */
    public function allowedTransitions(): array
    {
        return match ($this) {
            self::Pending => [self::Confirmed, self::Rejected],
            self::Confirmed, self::Rejected => [], // terminal states
        };
    }

    /**
     * Check whether a transition to the given status is valid.
     */
    public function canTransitionTo(self $target): bool
    {
        return in_array($target, $this->allowedTransitions(), true);
    }

    /**
     * Whether this is a terminal (final) state.
     */
    public function isTerminal(): bool
    {
        return empty($this->allowedTransitions());
    }
}
