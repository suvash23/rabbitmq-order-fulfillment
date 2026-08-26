<?php

use App\Http\Controllers\OrderController;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\Route;

/*
|--------------------------------------------------------------------------
| API Routes  —  Phase 8: Integrating with Laravel Web API
|--------------------------------------------------------------------------
|
| These routes live under the /api prefix (configured in bootstrap/app.php).
| No authentication middleware is added in this phase — we are focused on
| the RabbitMQ integration pattern, not auth.
|
*/

Route::prefix('orders')->group(function () {
    /*
     * POST /api/orders
     * ─────────────────────────────────────────────────────────────
     * Validate → Persist → Publish `order.placed` to shop.events
     * → Respond 201.
     *
     * Example body:
     * {
     *   "product":     "Mechanical Keyboard",
     *   "quantity":    2,
     *   "total_price": 199.98
     * }
     */
    Route::post('/', [OrderController::class, 'store'])->name('orders.store');

    /*
     * GET /api/orders
     * ─────────────────────────────────────────────────────────────
     * Returns the 20 most-recent orders from PostgreSQL.
     * Useful for verifying DB persistence without a separate DB client.
     */
    Route::get('/', [OrderController::class, 'index'])->name('orders.index');
});
