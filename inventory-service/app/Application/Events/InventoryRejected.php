<?php

namespace App\Application\Events;

/**
 * Event payload builder for InventoryRejected.
 *
 * Published when inventory reservation fails (e.g. insufficient_stock, product_not_found).
 * Generates a deterministic event_id per order so Outbox retries stay idempotent.
 */
class InventoryRejected
{
    public static function payload(
        int    $orderId,
        int    $productId,
        int    $quantityRequested,
        string $reason,
        string $correlationId,
    ): array {
        return [
            'event_id'       => self::eventId($orderId),
            'event'          => 'inventory.rejected',
            'occurred_at'    => now()->toISOString(),
            'version'        => 1,
            'correlation_id' => $correlationId,
            'data'           => [
                'order_id'           => $orderId,
                'product_id'         => $productId,
                'quantity_requested' => $quantityRequested,
                'reason'             => $reason,
            ],
        ];
    }

    /**
     * Generate a stable event ID for an InventoryRejected event.
     *
     * Format: evt_inv_rej_{order_id}_{suffix}
     */
    public static function eventId(int $orderId): string
    {
        $suffix = substr(md5("inventory_rejected_{$orderId}"), 0, 8);

        return "evt_inv_rej_{$orderId}_{$suffix}";
    }
}
