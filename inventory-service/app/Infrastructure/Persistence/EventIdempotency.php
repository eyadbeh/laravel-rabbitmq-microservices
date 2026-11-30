<?php

namespace App\Infrastructure\Persistence;

use App\Models\ProcessedMessage;
use Illuminate\Database\QueryException;
use Illuminate\Database\UniqueConstraintViolationException;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Redis;

/**
 * Two-layer idempotency helper combining Redis cache optimization
 * with authoritative database persistence.
 *
 * Layer 1 (Redis): Fast lookup to short-circuit obvious duplicates.
 *   Never trusted blindly — a Redis hit is always verified against the DB
 *   before acknowledging, and Redis unavailability gracefully falls back to DB.
 *
 * Layer 2 (Database): `processed_messages` table with UNIQUE constraint on event_id.
 *   Inserted inside the same DB transaction as the business operation.
 */
class EventIdempotency
{
    public function __construct(
        private readonly string $servicePrefix = 'inventory-svc',
        private readonly int    $ttlSeconds = 86400,
    ) {}

    /**
     * Build a service-namespaced Redis key to avoid collisions across services.
     */
    public function redisKey(string $eventId): string
    {
        return "{$this->servicePrefix}:processed:{$eventId}";
    }

    /**
     * Check whether the event has already been processed and committed.
     */
    public function isAlreadyProcessed(string $eventId): bool
    {
        $redisHit = $this->existsInRedis($eventId);

        if ($redisHit) {
            // Confirm against authoritative DB state (protects against stale Redis keys)
            if ($this->existsInDatabase($eventId)) {
                return true;
            }

            Log::warning('Idempotency: Stale Redis key detected (missing in DB), continuing processing', [
                'event_id' => $eventId,
                'key'      => $this->redisKey($eventId),
            ]);

            return false;
        }

        // Redis missed or was unavailable — check the authoritative DB
        if ($this->existsInDatabase($eventId)) {
            $this->markInRedis($eventId);
            return true;
        }

        return false;
    }

    /**
     * Register an event as processed inside an active DB transaction.
     *
     * Relies on the UNIQUE constraint on event_id to protect against concurrent duplicates.
     */
    public function recordInTransaction(string $eventId, string $eventName): ProcessedMessage
    {
        return ProcessedMessage::create([
            'event_id'     => $eventId,
            'event_name'   => $eventName,
            'processed_at' => now(),
        ]);
    }

    /**
     * Best-effort update of the Redis idempotency cache after DB commit.
     *
     * Failures are logged and swallowed so Redis downtime never breaks processing.
     */
    public function markInRedis(string $eventId): void
    {
        try {
            Redis::setex($this->redisKey($eventId), $this->ttlSeconds, '1');
        } catch (\Throwable $e) {
            Log::warning('Idempotency: Failed to write Redis cache (degrading gracefully)', [
                'event_id' => $eventId,
                'error'    => $e->getMessage(),
            ]);
        }
    }

    /**
     * Determine whether an exception represents a duplicate processed_messages conflict
     * for the given event_id (and confirm the record exists in the DB).
     */
    public function isDuplicateViolation(\Throwable $e, string $eventId): bool
    {
        $isUniqueViolation = $e instanceof UniqueConstraintViolationException
            || ($e instanceof QueryException && (string) $e->getCode() === '23000');

        if (! $isUniqueViolation) {
            return false;
        }

        return $this->existsInDatabase($eventId);
    }

    private function existsInRedis(string $eventId): bool
    {
        try {
            return (bool) Redis::exists($this->redisKey($eventId));
        } catch (\Throwable $e) {
            Log::warning('Idempotency: Redis unavailable during lookup (falling back to DB)', [
                'event_id' => $eventId,
                'error'    => $e->getMessage(),
            ]);

            return false;
        }
    }

    private function existsInDatabase(string $eventId): bool
    {
        return ProcessedMessage::where('event_id', $eventId)->exists();
    }
}
