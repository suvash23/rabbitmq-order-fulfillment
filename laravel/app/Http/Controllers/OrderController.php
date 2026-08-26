<?php

namespace App\Http\Controllers;

use App\Models\Order;
use App\Services\RabbitMQService;
use Illuminate\Http\JsonResponse;
use Illuminate\Http\Request;
use Illuminate\Support\Carbon;
use Illuminate\Validation\ValidationException;

/**
 * OrderController
 *
 * Handles the POST /api/orders endpoint.
 *
 * FLOW (the "Transactional Outbox" lite pattern)
 * -----------------------------------------------
 * 1. Validate incoming JSON.
 * 2. Persist the Order to PostgreSQL (status = 'pending').
 *    → If RabbitMQ is down, the DB record still exists so no order
 *      is silently lost. Phase 10 (DLX) adds a formal retry path.
 * 3. Publish an `order.placed` event to the shop.events topic exchange.
 *    The routing key `order.placed` matches:
 *      - topic_consumer_orders.php   (binds `order.*`)
 *      - topic_consumer_audit.php    (binds `#`)
 *    It does NOT match topic_consumer_payments.php (binds `payment.#`).
 * 4. Stamp `event_routed_at` on the DB record.
 * 5. Return a 201 JSON response.
 *
 * WHY save to DB BEFORE publishing?
 * ----------------------------------
 * If we publish first and then the DB write fails, a consumer might try
 * to look up an order that doesn't exist yet.  Saving first guarantees
 * the record is there by the time any consumer processes the event.
 */
class OrderController extends Controller
{
    public function __construct(
        private readonly RabbitMQService $rabbitMQ
    ) {
    }

    // ─────────────────────────────────────────────────────────────
    // POST /api/orders
    // ─────────────────────────────────────────────────────────────

    public function store(Request $request): JsonResponse
    {
        // ── Step 1: Validate ──────────────────────────────────────
        $validated = $request->validate([
            'product' => ['required', 'string', 'max:255'],
            'quantity' => ['required', 'integer', 'min:1'],
            'total_price' => ['required', 'numeric', 'min:0.01'],
        ]);

        // ── Step 2: Persist to PostgreSQL ─────────────────────────
        $order = Order::create([
            'product' => $validated['product'],
            'quantity' => $validated['quantity'],
            'total_price' => $validated['total_price'],
            'status' => 'pending',
        ]);

        // ── Step 3: Build the event payload ───────────────────────
        //
        // CONCEPT: Routing Key Strategy
        //
        // We use 'order.placed' as the routing key.
        // In Phase 7 (topic_producer.php) this was hard-coded.
        // Here it comes from real application logic — the controller
        // decides what event just occurred and names it accordingly.
        //
        // Future events from this controller might use:
        //   'order.cancelled'  — if the user cancels
        //   'order.updated'    — if quantity or address changes
        //
        $routingKey = 'order.placed';

        $payload = [
            'order_id' => $order->id,         // UUID — same in DB & broker
            'product' => $order->product,
            'quantity' => $order->quantity,
            'total_price' => (float) $order->total_price,
            'status' => $order->status,
            'occurred_at' => now()->toIso8601String(),
        ];

        // ── Step 4: Publish to RabbitMQ ───────────────────────────
        $this->rabbitMQ->publish($routingKey, $payload);

        // Stamp the time we handed the message to the broker
        $order->update(['event_routed_at' => Carbon::now()]);

        // ── Step 5: Respond ───────────────────────────────────────
        return response()->json([
            'message' => 'Order placed and event published.',
            'order' => [
                'id' => $order->id,
                'product' => $order->product,
                'quantity' => $order->quantity,
                'total_price' => (float) $order->total_price,
                'status' => $order->status,
                'event_routed_at' => $order->event_routed_at?->toIso8601String(),
                'created_at' => $order->created_at?->toIso8601String(),
            ],
            'routing_key' => $routingKey,
            'exchange' => 'shop.events',
        ], 201);
    }

    // ─────────────────────────────────────────────────────────────
    // GET /api/orders
    // ─────────────────────────────────────────────────────────────

    /**
     * Return the 20 most-recent orders so you can verify DB persistence
     * without needing a separate database client.
     */
    public function index(): JsonResponse
    {
        $orders = Order::latest()->limit(20)->get([
            'id',
            'product',
            'quantity',
            'total_price',
            'status',
            'event_routed_at',
            'created_at',
        ]);

        return response()->json([
            'count' => $orders->count(),
            'orders' => $orders,
        ]);
    }
}
