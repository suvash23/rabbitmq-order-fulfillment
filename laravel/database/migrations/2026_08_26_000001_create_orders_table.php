<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

/**
 * Phase 8 Migration: orders table
 *
 * PURPOSE
 * -------
 * Persist every order that hits POST /api/orders to PostgreSQL.
 * The record acts as the source of truth; RabbitMQ is the event
 * transport on top of it.
 *
 * COLUMNS
 * -------
 * id          — UUID primary key (better than auto-increment for
 *               distributed systems; can be set by the client or
 *               generated server-side before publishing to the broker)
 * product     — what was ordered (free text for simplicity)
 * quantity    — how many units
 * total_price — monetary value (decimal for accuracy, never float)
 * status      — lifecycle state; starts as 'pending' and is updated
 *               by downstream consumers (Phase 9+)
 * event_routed_at — timestamp set the moment we publish to RabbitMQ;
 *                   lets us measure broker latency in Phase 9+
 * timestamps  — standard created_at / updated_at
 */
return new class extends Migration {
    public function up(): void
    {
        Schema::create('orders', function (Blueprint $table) {
            $table->uuid('id')->primary();
            $table->string('product');
            $table->unsignedInteger('quantity')->default(1);
            $table->decimal('total_price', 10, 2);
            $table->string('status')->default('pending');
            $table->timestamp('event_routed_at')->nullable();
            $table->timestamps();
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('orders');
    }
};
