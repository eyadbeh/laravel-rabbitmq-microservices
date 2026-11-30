<?php

namespace App\Models;

use Illuminate\Database\Eloquent\Model;

/**
 * Tracks processed events for database-backed idempotency.
 *
 * The unique constraint on event_id is the ultimate protection against
 * duplicate processing. Redis is a fast optimization layer on top of this.
 */
class ProcessedMessage extends Model
{
    protected $guarded = [];

    protected function casts(): array
    {
        return [
            'processed_at' => 'datetime',
        ];
    }
}
