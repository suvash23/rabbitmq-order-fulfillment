<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

/**
 * Phase 9 Migration: add notification_sent_at to orders
 *
 * PURPOSE
 * ─────────────────────────────────────────────────────────────
 * The Notification Consumer stamps this column when it dispatches
 * a customer notification. This gives us a full audit trail:
 *
 *   created_at         — order persisted to DB by the API
 *   event_routed_at    — event published to RabbitMQ (Phase 8)
 *   notification_sent_at — notification dispatched by consumer (Phase 9)
 *
 * Together they let you calculate end-to-end latency across the
 * entire message pipeline.
 */
return new class extends Migration {
    public function up(): void
    {
        Schema::table('orders', function (Blueprint $table) {
            $table->timestamp('notification_sent_at')->nullable()->after('event_routed_at');
        });
    }

    public function down(): void
    {
        Schema::table('orders', function (Blueprint $table) {
            $table->dropColumn('notification_sent_at');
        });
    }
};
