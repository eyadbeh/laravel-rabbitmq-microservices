<?php

namespace App\Application\Events;

/**
 * Event payload builder for OrderCreated.
 *
 * Generates a stable, deterministic event_id based on the order_id,
 * ensuring the same order always produces the same event_id.
 * This is critical for Outbox republishing — we never generate a
 * new event_id on retry.
 */
class OrderCreated
{
    /**
     * Build the event payload for an order.
     *
     * @param  int    $orderId
     * @param  int    $productId
     * @param  int    $quantity
     * @return array  The complete event payload
     */
    public static function payload(int $orderId, int $productId, int $quantity): array
    {
        return [
            'event_id'    => self::eventId($orderId),
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'   => $orderId,
                'product_id' => $productId,
                'quantity'   => $quantity,
            ],
        ];
    }

    /**
     * Generate a stable event ID for an order.
     *
     * Format: evt_ord_crt_{order_id}_{suffix}
     * The suffix is a short hash based on the order_id to add uniqueness
     * while remaining deterministic.
     */
    public static function eventId(int $orderId): string
    {
        $suffix = substr(md5("order_created_{$orderId}"), 0, 8);

        return "evt_ord_crt_{$orderId}_{$suffix}";
    }
}
