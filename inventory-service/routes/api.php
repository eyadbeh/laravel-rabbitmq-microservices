<?php

use App\Http\Controllers\InventoryController;
use Illuminate\Support\Facades\Route;

/*
|--------------------------------------------------------------------------
| Inventory Service API Routes
|--------------------------------------------------------------------------
|
| GET /api/inventory/{productId} — Get current stock for a product
|
*/

Route::get('/inventory/{productId}', [InventoryController::class, 'show'])
    ->whereNumber('productId');
