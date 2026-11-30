<?php

namespace App\Infrastructure\Persistence;

use Illuminate\Database\Eloquent\Model;

/**
 * Transactional Outbox record for inventory result events.
 *
 * Each row represents an event (InventoryReserved or InventoryRejected)
 * that must be published to RabbitMQ. Stored in the SAME database transaction
 * as the stock reservation and ProcessedMessage record, guaranteeing atomicity.
 */
class OutboxMessage extends Model
{
    protected $guarded = [];

    protected function casts(): array
    {
        return [
            'payload'      => 'array',
            'published'    => 'boolean',
            'published_at' => 'datetime',
            'attempts'     => 'integer',
        ];
    }

    /**
     * Scope: unpublished messages ordered by creation time.
     */
    public function scopePending($query)
    {
        return $query->where('published', false)
                     ->orderBy('created_at', 'asc');
    }

    /**
     * Mark as successfully published.
     */
    public function markPublished(): void
    {
        $this->update([
            'published'    => true,
            'published_at' => now(),
        ]);
    }

    /**
     * Record a failed publish attempt.
     */
    public function recordFailure(string $error): void
    {
        $this->update([
            'attempts'   => $this->attempts + 1,
            'last_error' => $error,
        ]);
    }
}
