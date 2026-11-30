<?php

namespace Tests\Feature\Application\Commands;

use App\Application\Commands\ReserveStock\ReserveStockCommand;
use App\Application\Commands\ReserveStock\ReserveStockHandler;
use App\Domain\Inventory\Models\Inventory;
use App\Infrastructure\Persistence\EventIdempotency;
use App\Infrastructure\Persistence\OutboxMessage;
use App\Models\ProcessedMessage;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Redis;
use Tests\TestCase;

/**
 * Tests verifying idempotency, Transactional Outbox, transaction atomicity,
 * and Redis fallback inside ReserveStockHandler.
 */
class ReserveStockIdempotencyAndOutboxTest extends TestCase
{
    use RefreshDatabase;

    private ReserveStockHandler $handler;

    /** @var string[] */
    private array $eventIds = [];

    protected function setUp(): void
    {
        parent::setUp();
        $this->handler = new ReserveStockHandler(new EventIdempotency('inventory-svc-test'));
    }

    protected function tearDown(): void
    {
        foreach ($this->eventIds as $eventId) {
            try {
                Redis::del("inventory-svc-test:processed:{$eventId}");
            } catch (\Throwable) {
            }
        }

        parent::tearDown();
    }

    public function test_successful_reservation_writes_processed_message_and_outbox_atomically(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);
        $eventId = 'evt_ord_crt_10_' . uniqid();
        $this->eventIds[] = $eventId;

        $result = $this->handler->handle(new ReserveStockCommand(
            orderId:       10,
            productId:     50,
            quantity:      4,
            eventId:       $eventId,
            correlationId: $eventId,
        ));

        $this->assertTrue($result['success']);
        $this->assertFalse($result['duplicate']);
        $this->assertSame(96, $result['remaining_stock']);

        $this->assertDatabaseHas('processed_messages', [
            'event_id'   => $eventId,
            'event_name' => 'order.created',
        ]);

        $this->assertDatabaseHas('outbox_messages', [
            'event_name'  => 'inventory.reserved',
            'exchange'    => 'inventory_events_exchange',
            'routing_key' => 'inventory.reserved',
            'published'   => false,
        ]);

        $outbox = OutboxMessage::first();
        $this->assertSame($eventId, $outbox->payload['correlation_id']);
        $this->assertSame(10, $outbox->payload['data']['order_id']);
        $this->assertSame(4, $outbox->payload['data']['quantity_reserved']);
        $this->assertSame(96, $outbox->payload['data']['remaining_stock']);
    }

    public function test_rejected_reservation_writes_processed_message_and_rejected_outbox(): void
    {
        Inventory::create(['product_id' => 52, 'available_quantity' => 2]);
        $eventId = 'evt_ord_crt_11_' . uniqid();
        $this->eventIds[] = $eventId;

        $result = $this->handler->handle(new ReserveStockCommand(
            orderId:       11,
            productId:     52,
            quantity:      5,
            eventId:       $eventId,
            correlationId: $eventId,
        ));

        $this->assertFalse($result['success']);
        $this->assertFalse($result['duplicate']);
        $this->assertSame('insufficient_stock', $result['reason']);

        $this->assertDatabaseHas('inventories', ['product_id' => 52, 'available_quantity' => 2]);
        $this->assertDatabaseHas('processed_messages', ['event_id' => $eventId]);
        $this->assertDatabaseHas('outbox_messages', [
            'event_name'  => 'inventory.rejected',
            'routing_key' => 'inventory.rejected',
        ]);

        $outbox = OutboxMessage::first();
        $this->assertSame('insufficient_stock', $outbox->payload['data']['reason']);
    }

    public function test_duplicate_event_is_skipped_and_stock_decrements_only_once(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);
        $eventId = 'evt_ord_crt_12_' . uniqid();
        $this->eventIds[] = $eventId;

        $command = new ReserveStockCommand(
            orderId:       12,
            productId:     50,
            quantity:      10,
            eventId:       $eventId,
            correlationId: $eventId,
        );

        $first  = $this->handler->handle($command);
        $second = $this->handler->handle($command);

        $this->assertFalse($first['duplicate']);
        $this->assertTrue($second['duplicate']);
        $this->assertTrue($second['success']);

        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 90]);
        $this->assertDatabaseCount('processed_messages', 1);
        $this->assertDatabaseCount('outbox_messages', 1);
    }

    public function test_duplicate_event_still_detected_by_db_when_redis_is_unavailable(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);
        $eventId = 'evt_ord_crt_13_' . uniqid();

        $command = new ReserveStockCommand(
            orderId:       13,
            productId:     50,
            quantity:      15,
            eventId:       $eventId,
            correlationId: $eventId,
        );

        // Simulate Redis being completely down during both attempts
        Redis::shouldReceive('exists')->twice()->andThrow(new \RuntimeException('Redis down'));
        Redis::shouldReceive('setex')->twice()->andThrow(new \RuntimeException('Redis down'));

        $first  = $this->handler->handle($command);
        $second = $this->handler->handle($command);

        $this->assertFalse($first['duplicate']);
        $this->assertTrue($second['duplicate']);
        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 85]);
        $this->assertDatabaseCount('outbox_messages', 1);
    }

    public function test_failure_during_processing_rolls_back_all_database_changes(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);
        $eventId = 'evt_ord_crt_14_' . uniqid();
        $this->eventIds[] = $eventId;

        // Simulate a failure while inserting the outbox record AFTER inventory decrement
        OutboxMessage::creating(function () {
            throw new \RuntimeException('Simulated DB write failure');
        });

        try {
            $this->handler->handle(new ReserveStockCommand(
                orderId:       14,
                productId:     50,
                quantity:      20,
                eventId:       $eventId,
                correlationId: $eventId,
            ));

            $this->fail('Expected RuntimeException was not thrown');
        } catch (\RuntimeException $e) {
            $this->assertSame('Simulated DB write failure', $e->getMessage());
        } finally {
            OutboxMessage::flushEventListeners();
        }

        // Everything must have rolled back cleanly — stock untouched, no processed record
        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 100]);
        $this->assertDatabaseCount('processed_messages', 0);
        $this->assertDatabaseCount('outbox_messages', 0);
    }

    public function test_zero_quantity_throws_invalid_argument(): void
    {
        $this->expectException(\InvalidArgumentException::class);

        $this->handler->handle(new ReserveStockCommand(
            orderId:       15,
            productId:     50,
            quantity:      0,
            eventId:       'evt_zero_' . uniqid(),
            correlationId: 'evt_zero',
        ));
    }
}
