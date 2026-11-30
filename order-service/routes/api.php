<?php

use App\Http\Controllers\OrderController;
use Illuminate\Support\Facades\Route;

/*
|--------------------------------------------------------------------------
| Order Service API Routes
|--------------------------------------------------------------------------
|
| POST /api/orders          — Create a new order (async processing)
| GET  /api/orders          — List all orders (paginated)
| GET  /api/orders/{id}     — Get order details
| GET  /api/orders/{id}/status — Get order status only
|
*/

Route::prefix('orders')->group(function () {
    Route::post('/',            [OrderController::class, 'store']);
    Route::get('/',             [OrderController::class, 'index']);
    Route::get('/{id}',         [OrderController::class, 'show']);
    Route::get('/{id}/status',  [OrderController::class, 'status']);
});
