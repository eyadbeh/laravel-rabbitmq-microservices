<?php

namespace Tests\Unit\Application\Events;

use App\Application\Events\OrderCreated;
use PHPUnit\Framework\TestCase;

/**
 * Unit tests for OrderCreated event payload builder.
 */
class OrderCreatedTest extends TestCase
{
    public function test_payload_has_correct_structure(): void
    {
        $payload = OrderCreated::payload(orderId: 1, productId: 50, quantity: 2);

        $this->assertArrayHasKey('event_id', $payload);
        $this->assertArrayHasKey('event', $payload);
        $this->assertArrayHasKey('occurred_at', $payload);
        $this->assertArrayHasKey('version', $payload);
        $this->assertArrayHasKey('data', $payload);

        $this->assertSame('order.created', $payload['event']);
        $this->assertSame(1, $payload['version']);
        $this->assertSame(1, $payload['data']['order_id']);
        $this->assertSame(50, $payload['data']['product_id']);
        $this->assertSame(2, $payload['data']['quantity']);
    }

    public function test_event_id_is_stable_for_same_order(): void
    {
        $id1 = OrderCreated::eventId(42);
        $id2 = OrderCreated::eventId(42);

        $this->assertSame($id1, $id2, 'Same order_id must produce the same event_id');
    }

    public function test_event_id_is_different_for_different_orders(): void
    {
        $id1 = OrderCreated::eventId(1);
        $id2 = OrderCreated::eventId(2);

        $this->assertNotSame($id1, $id2);
    }

    public function test_event_id_follows_format(): void
    {
        $eventId = OrderCreated::eventId(123);

        $this->assertMatchesRegularExpression(
            '/^evt_ord_crt_123_[a-f0-9]{8}$/',
            $eventId,
        );
    }

    public function test_payload_event_id_matches_event_id_method(): void
    {
        $payload = OrderCreated::payload(orderId: 99, productId: 50, quantity: 1);

        $this->assertSame(
            OrderCreated::eventId(99),
            $payload['event_id'],
        );
    }
}
