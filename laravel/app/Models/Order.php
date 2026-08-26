<?php

namespace App\Models;

use Illuminate\Database\Eloquent\Model;
use Illuminate\Support\Str;

/**
 * Order Model
 *
 * Represents a single order persisted to PostgreSQL.
 *
 * KEY DESIGN DECISIONS
 * --------------------
 * 1. UUID primary key ($incrementing = false, $keyType = 'string')
 *    UUIDs can be generated before hitting the database, which means
 *    the same ID can be embedded in the RabbitMQ message payload.
 *    Consumers in Phase 9+ can then look up the original order without
 *    needing a second API call.
 *
 * 2. $fillable instead of $guarded
 *    Explicit whitelist prevents over-assignment vulnerabilities.
 *
 * 3. No $casts for 'status' — it's a plain string here.
 *    Phase 10 (DLX) may promote it to an Enum.
 */
class Order extends Model
{
    protected $table = 'orders';

    // UUIDs are strings, not auto-incrementing integers
    public $incrementing = false;
    protected $keyType = 'string';

    protected $fillable = [
        'id',
        'product',
        'quantity',
        'total_price',
        'status',
        'event_routed_at',
        'notification_sent_at',
    ];

    protected $casts = [
        'quantity' => 'integer',
        'total_price' => 'decimal:2',
        'event_routed_at' => 'datetime',
        'notification_sent_at' => 'datetime',
    ];

    /**
     * Auto-generate a UUID when creating a new Order
     * without an explicit 'id'.
     */
    protected static function booted(): void
    {
        static::creating(function (Order $order) {
            if (empty($order->id)) {
                $order->id = (string) Str::uuid();
            }
        });
    }
}
