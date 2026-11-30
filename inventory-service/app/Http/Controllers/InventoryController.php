<?php

namespace App\Http\Controllers;

use App\Application\Queries\GetProductStock\GetProductStockHandler;
use App\Application\Queries\GetProductStock\GetProductStockQuery;
use Illuminate\Http\JsonResponse;

/**
 * Thin API controller for Inventory Service.
 *
 * Only exposes read queries against the Inventory database.
 * Stock reservations happen asynchronously via RabbitMQ events.
 */
class InventoryController extends Controller
{
    /**
     * GET /api/inventory/{productId}
     *
     * Retrieve current available stock for a product.
     */
    public function show(int $productId, GetProductStockHandler $handler): JsonResponse
    {
        $result = $handler->handle(new GetProductStockQuery(productId: $productId));

        return response()->json($result);
    }
}
