<?php

namespace App\Application\Events;

/**
 * Event payload builder for InventoryReserved.
 *
 * Published when inventory stock is successfully reserved for an order.
 * Generates a deterministic event_id per order so Outbox retries stay idempotent.
 */
class InventoryReserved
{
    public static function payload(
        int    $orderId,
        int    $productId,
        int    $quantityReserved,
        int    $remainingStock,
        string $correlationId,
    ): array {
        return [
            'event_id'       => self::eventId($orderId),
            'event'          => 'inventory.reserved',
            'occurred_at'    => now()->toISOString(),
            'version'        => 1,
            'correlation_id' => $correlationId,
            'data'           => [
                'order_id'          => $orderId,
                'product_id'        => $productId,
                'quantity_reserved' => $quantityReserved,
                'remaining_stock'   => $remainingStock,
            ],
        ];
    }

    /**
     * Generate a stable event ID for an InventoryReserved event.
     *
     * Format: evt_inv_res_{order_id}_{suffix}
     */
    public static function eventId(int $orderId): string
    {
        $suffix = substr(md5("inventory_reserved_{$orderId}"), 0, 8);

        return "evt_inv_res_{$orderId}_{$suffix}";
    }
}
