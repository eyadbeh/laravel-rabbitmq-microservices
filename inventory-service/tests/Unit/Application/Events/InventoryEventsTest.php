<?php

namespace Tests\Unit\Application\Events;

use App\Application\Events\InventoryRejected;
use App\Application\Events\InventoryReserved;
use PHPUnit\Framework\TestCase;

/**
 * Unit tests for InventoryReserved and InventoryRejected event builders.
 */
class InventoryEventsTest extends TestCase
{
    public function test_inventory_reserved_payload_has_expected_contract(): void
    {
        $payload = InventoryReserved::payload(
            orderId:          123,
            productId:        50,
            quantityReserved: 2,
            remainingStock:   98,
            correlationId:    'evt_ord_crt_123_abcd1234',
        );

        $this->assertArrayHasKey('event_id', $payload);
        $this->assertArrayHasKey('occurred_at', $payload);
        $this->assertSame('inventory.reserved', $payload['event']);
        $this->assertSame(1, $payload['version']);
        $this->assertSame('evt_ord_crt_123_abcd1234', $payload['correlation_id']);
        $this->assertSame([
            'order_id'          => 123,
            'product_id'        => 50,
            'quantity_reserved' => 2,
            'remaining_stock'   => 98,
        ], $payload['data']);
    }

    public function test_inventory_rejected_payload_has_expected_contract(): void
    {
        $payload = InventoryRejected::payload(
            orderId:           124,
            productId:         52,
            quantityRequested: 5,
            reason:            'insufficient_stock',
            correlationId:     'evt_ord_crt_124_abcd1234',
        );

        $this->assertArrayHasKey('event_id', $payload);
        $this->assertArrayHasKey('occurred_at', $payload);
        $this->assertSame('inventory.rejected', $payload['event']);
        $this->assertSame(1, $payload['version']);
        $this->assertSame('evt_ord_crt_124_abcd1234', $payload['correlation_id']);
        $this->assertSame([
            'order_id'           => 124,
            'product_id'         => 52,
            'quantity_requested' => 5,
            'reason'             => 'insufficient_stock',
        ], $payload['data']);
    }

    public function test_event_ids_follow_format_and_are_deterministic(): void
    {
        $res1 = InventoryReserved::eventId(123);
        $res2 = InventoryReserved::eventId(123);
        $rej1 = InventoryRejected::eventId(123);
        $rej2 = InventoryRejected::eventId(123);

        $this->assertSame($res1, $res2);
        $this->assertSame($rej1, $rej2);
        $this->assertNotSame($res1, $rej1);

        $this->assertMatchesRegularExpression('/^evt_inv_res_123_[a-f0-9]{8}$/', $res1);
        $this->assertMatchesRegularExpression('/^evt_inv_rej_123_[a-f0-9]{8}$/', $rej1);
        $this->assertNotSame(InventoryReserved::eventId(123), InventoryReserved::eventId(124));
    }
}
