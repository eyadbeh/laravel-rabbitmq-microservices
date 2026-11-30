<?php

namespace Tests\Feature\Infrastructure\Persistence;

use App\Infrastructure\Persistence\EventIdempotency;
use App\Models\ProcessedMessage;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Redis;
use Tests\TestCase;

/**
 * Tests for the two-layer EventIdempotency guard (Redis + Database).
 */
class EventIdempotencyTest extends TestCase
{
    use RefreshDatabase;

    private EventIdempotency $idempotency;

    /** @var string[] */
    private array $createdKeys = [];

    protected function setUp(): void
    {
        parent::setUp();
        $this->idempotency = new EventIdempotency('inventory-svc-test');
    }

    protected function tearDown(): void
    {
        foreach ($this->createdKeys as $key) {
            try {
                Redis::del($key);
            } catch (\Throwable) {
            }
        }

        parent::tearDown();
    }

    public function test_returns_false_when_not_in_redis_or_db(): void
    {
        $eventId = 'evt_fresh_' . uniqid();

        $this->assertFalse($this->idempotency->isAlreadyProcessed($eventId));
    }

    public function test_returns_true_when_confirmed_in_both_redis_and_db(): void
    {
        $eventId = 'evt_both_' . uniqid();
        $this->createdKeys[] = $this->idempotency->redisKey($eventId);

        ProcessedMessage::create([
            'event_id'     => $eventId,
            'event_name'   => 'order.created',
            'processed_at' => now(),
        ]);
        $this->idempotency->markInRedis($eventId);

        $this->assertTrue($this->idempotency->isAlreadyProcessed($eventId));
    }

    public function test_stale_redis_key_missing_in_db_does_not_skip_processing(): void
    {
        $eventId = 'evt_stale_' . uniqid();
        $this->createdKeys[] = $this->idempotency->redisKey($eventId);

        // Redis says processed, but DB has NO matching record
        $this->idempotency->markInRedis($eventId);

        $this->assertFalse(
            $this->idempotency->isAlreadyProcessed($eventId),
            'Must never skip based solely on stale Redis key when DB lacks the record',
        );
    }

    public function test_db_fallback_works_when_redis_is_unavailable(): void
    {
        $eventId = 'evt_redis_down_' . uniqid();

        ProcessedMessage::create([
            'event_id'     => $eventId,
            'event_name'   => 'order.created',
            'processed_at' => now(),
        ]);

        Redis::shouldReceive('exists')->once()->andThrow(new \RuntimeException('Connection refused'));
        Redis::shouldReceive('setex')->once()->andThrow(new \RuntimeException('Connection refused'));

        $this->assertTrue(
            $this->idempotency->isAlreadyProcessed($eventId),
            'Database-backed idempotency must still detect duplicates when Redis is down',
        );
    }
}
