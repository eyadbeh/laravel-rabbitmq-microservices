<?php

namespace Tests\Feature\Infrastructure\Persistence;

use App\Infrastructure\Persistence\OutboxMessage;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Tests\TestCase;

/**
 * Tests for the Inventory Service OutboxMessage model.
 */
class OutboxMessageTest extends TestCase
{
    use RefreshDatabase;

    public function test_it_creates_an_outbox_message_with_defaults(): void
    {
        $outbox = OutboxMessage::create([
            'event_id'    => 'evt_inv_res_test_1',
            'event_name'  => 'inventory.reserved',
            'exchange'    => 'inventory_events_exchange',
            'routing_key' => 'inventory.reserved',
            'payload'     => ['event_id' => 'evt_inv_res_test_1', 'data' => ['order_id' => 1]],
        ]);

        $outbox->refresh();

        $this->assertFalse($outbox->published);
        $this->assertSame(0, $outbox->attempts);
        $this->assertNull($outbox->published_at);
        $this->assertIsArray($outbox->payload);
    }

    public function test_pending_scope_returns_unpublished_in_creation_order(): void
    {
        OutboxMessage::create([
            'event_id' => 'evt_1', 'event_name' => 'inventory.reserved',
            'exchange' => 'inventory_events_exchange', 'routing_key' => 'inventory.reserved',
            'payload' => [], 'published' => false,
        ]);
        OutboxMessage::create([
            'event_id' => 'evt_2', 'event_name' => 'inventory.reserved',
            'exchange' => 'inventory_events_exchange', 'routing_key' => 'inventory.reserved',
            'payload' => [], 'published' => true, 'published_at' => now(),
        ]);
        OutboxMessage::create([
            'event_id' => 'evt_3', 'event_name' => 'inventory.rejected',
            'exchange' => 'inventory_events_exchange', 'routing_key' => 'inventory.rejected',
            'payload' => [], 'published' => false,
        ]);

        $pending = OutboxMessage::pending()->get();

        $this->assertCount(2, $pending);
        $this->assertSame('evt_1', $pending[0]->event_id);
        $this->assertSame('evt_3', $pending[1]->event_id);
    }

    public function test_mark_published_and_record_failure(): void
    {
        $outbox = OutboxMessage::create([
            'event_id' => 'evt_fail_pub', 'event_name' => 'inventory.reserved',
            'exchange' => 'inventory_events_exchange', 'routing_key' => 'inventory.reserved',
            'payload' => [],
        ]);

        $outbox->recordFailure('Broker offline');
        $outbox->refresh();
        $this->assertSame(1, $outbox->attempts);
        $this->assertSame('Broker offline', $outbox->last_error);

        $outbox->markPublished();
        $outbox->refresh();
        $this->assertTrue($outbox->published);
        $this->assertNotNull($outbox->published_at);
    }

    public function test_event_id_unique_constraint(): void
    {
        OutboxMessage::create([
            'event_id' => 'evt_dup', 'event_name' => 'inventory.reserved',
            'exchange' => 'inventory_events_exchange', 'routing_key' => 'inventory.reserved',
            'payload' => [],
        ]);

        $this->expectException(\Illuminate\Database\QueryException::class);

        OutboxMessage::create([
            'event_id' => 'evt_dup', 'event_name' => 'inventory.reserved',
            'exchange' => 'inventory_events_exchange', 'routing_key' => 'inventory.reserved',
            'payload' => [],
        ]);
    }
}
