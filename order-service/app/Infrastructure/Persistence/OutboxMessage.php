<?php

namespace App\Infrastructure\Persistence;

use Illuminate\Database\Eloquent\Model;

/**
 * Transactional Outbox record.
 *
 * Each row represents an event that must be published to RabbitMQ.
 * The business operation and this record are saved in the SAME database
 * transaction, guaranteeing atomicity.
 *
 * A separate background process (PublishOutboxCommand) picks up unpublished
 * records and sends them to RabbitMQ with Publisher Confirms.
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
