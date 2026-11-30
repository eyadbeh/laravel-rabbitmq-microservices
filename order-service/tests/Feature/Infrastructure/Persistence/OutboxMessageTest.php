<?php

namespace Tests\Feature\Infrastructure\Persistence;

use App\Infrastructure\Persistence\OutboxMessage;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Tests\TestCase;

/**
 * Tests for the OutboxMessage model and the Transactional Outbox pattern.
 */
class OutboxMessageTest extends TestCase
{
    use RefreshDatabase;

    public function test_it_creates_an_outbox_message(): void
    {
        $outbox = OutboxMessage::create([
            'event_id'    => 'evt_test_1',
            'event_name'  => 'order.created',
            'exchange'    => 'orders_exchange',
            'routing_key' => 'order.created',
            'payload'     => ['event_id' => 'evt_test_1', 'event' => 'order.created', 'data' => ['order_id' => 1]],
        ]);

        $this->assertDatabaseHas('outbox_messages', [
            'event_id'   => 'evt_test_1',
        ]);

        $outbox->refresh();
        $this->assertFalse($outbox->published);
        $this->assertSame(0, $outbox->attempts);
        $this->assertNull($outbox->published_at);
    }

    public function test_pending_scope_returns_unpublished_messages(): void
    {
        OutboxMessage::create([
            'event_id' => 'evt_1', 'event_name' => 'order.created',
            'exchange' => 'orders_exchange', 'routing_key' => 'order.created',
            'payload' => [], 'published' => false,
        ]);
        OutboxMessage::create([
            'event_id' => 'evt_2', 'event_name' => 'order.created',
            'exchange' => 'orders_exchange', 'routing_key' => 'order.created',
            'payload' => [], 'published' => true, 'published_at' => now(),
        ]);
        OutboxMessage::create([
            'event_id' => 'evt_3', 'event_name' => 'order.created',
            'exchange' => 'orders_exchange', 'routing_key' => 'order.created',
            'payload' => [], 'published' => false,
        ]);

        $pending = OutboxMessage::pending()->get();

        $this->assertCount(2, $pending);
        $this->assertSame('evt_1', $pending[0]->event_id);
        $this->assertSame('evt_3', $pending[1]->event_id);
    }

    public function test_mark_published_updates_record(): void
    {
        $outbox = OutboxMessage::create([
            'event_id' => 'evt_pub_test', 'event_name' => 'order.created',
            'exchange' => 'orders_exchange', 'routing_key' => 'order.created',
            'payload' => [],
        ]);

        $outbox->markPublished();

        $outbox->refresh();
        $this->assertTrue($outbox->published);
        $this->assertNotNull($outbox->published_at);
    }

    public function test_record_failure_increments_attempts(): void
    {
        $outbox = OutboxMessage::create([
            'event_id' => 'evt_fail_test', 'event_name' => 'order.created',
            'exchange' => 'orders_exchange', 'routing_key' => 'order.created',
            'payload' => [],
        ]);

        $outbox->recordFailure('Connection refused');
        $outbox->refresh();
        $this->assertSame(1, $outbox->attempts);
        $this->assertSame('Connection refused', $outbox->last_error);

        $outbox->recordFailure('Timeout');
        $outbox->refresh();
        $this->assertSame(2, $outbox->attempts);
        $this->assertSame('Timeout', $outbox->last_error);
    }

    public function test_event_id_unique_constraint(): void
    {
        OutboxMessage::create([
            'event_id' => 'evt_unique_test', 'event_name' => 'order.created',
            'exchange' => 'orders_exchange', 'routing_key' => 'order.created',
            'payload' => [],
        ]);

        $this->expectException(\Illuminate\Database\QueryException::class);

        OutboxMessage::create([
            'event_id' => 'evt_unique_test', 'event_name' => 'order.created',
            'exchange' => 'orders_exchange', 'routing_key' => 'order.created',
            'payload' => [],
        ]);
    }

    public function test_payload_is_cast_to_array(): void
    {
        $payload = [
            'event_id' => 'evt_cast_test',
            'event'    => 'order.created',
            'data'     => ['order_id' => 42, 'product_id' => 50],
        ];

        $outbox = OutboxMessage::create([
            'event_id' => 'evt_cast_test', 'event_name' => 'order.created',
            'exchange' => 'orders_exchange', 'routing_key' => 'order.created',
            'payload' => $payload,
        ]);

        $outbox->refresh();
        $this->assertIsArray($outbox->payload);
        $this->assertSame(42, $outbox->payload['data']['order_id']);
    }
}
