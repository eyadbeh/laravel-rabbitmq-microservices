<?php

namespace App\Http\Controllers;

use App\Application\Commands\CreateOrder\CreateOrderCommand;
use App\Application\Commands\CreateOrder\CreateOrderHandler;
use App\Application\Queries\GetOrderById\GetOrderByIdHandler;
use App\Application\Queries\GetOrderById\GetOrderByIdQuery;
use App\Application\Queries\GetOrderStatus\GetOrderStatusHandler;
use App\Application\Queries\GetOrderStatus\GetOrderStatusQuery;
use App\Application\Queries\GetOrdersList\GetOrdersListHandler;
use App\Application\Queries\GetOrdersList\GetOrdersListQuery;
use Illuminate\Http\JsonResponse;
use Illuminate\Http\Request;

/**
 * Thin API controller for Order Service.
 *
 * This controller only does:
 * 1. Validate the HTTP request.
 * 2. Build a Command or Query.
 * 3. Call the Handler (direct injection — no bus).
 * 4. Format the HTTP response.
 *
 * No business logic here.
 */
class OrderController extends Controller
{
    /**
     * POST /api/orders
     *
     * Create a new order. Returns 202 Accepted because the order
     * is accepted for async processing — inventory is NOT yet reserved.
     */
    public function store(Request $request, CreateOrderHandler $handler): JsonResponse
    {
        $validated = $request->validate([
            'product_id' => 'required|integer|min:1',
            'quantity'   => 'required|integer|min:1',
        ]);

        $order = $handler->handle(new CreateOrderCommand(
            productId: $validated['product_id'],
            quantity:  $validated['quantity'],
        ));

        return response()->json([
            'order_id' => $order->id,
            'status'   => $order->status->value,
            'message'  => 'Order accepted for processing.',
        ], 202);
    }

    /**
     * GET /api/orders
     *
     * List all orders with pagination.
     */
    public function index(Request $request, GetOrdersListHandler $handler): JsonResponse
    {
        $page    = (int) $request->query('page', 1);
        $perPage = (int) $request->query('per_page', 15);

        $orders = $handler->handle(new GetOrdersListQuery(
            page:    $page,
            perPage: min($perPage, 100),
        ));

        return response()->json($orders);
    }

    /**
     * GET /api/orders/{id}
     *
     * Get full order details.
     */
    public function show(int $id, GetOrderByIdHandler $handler): JsonResponse
    {
        $order = $handler->handle(new GetOrderByIdQuery(orderId: $id));

        return response()->json([
            'id'            => $order->id,
            'product_id'    => $order->product_id,
            'quantity'      => $order->quantity,
            'status'        => $order->status->value,
            'status_reason' => $order->status_reason,
            'created_at'    => $order->created_at->toISOString(),
            'updated_at'    => $order->updated_at->toISOString(),
        ]);
    }

    /**
     * GET /api/orders/{id}/status
     *
     * Get order status only (lightweight query).
     */
    public function status(int $id, GetOrderStatusHandler $handler): JsonResponse
    {
        $result = $handler->handle(new GetOrderStatusQuery(orderId: $id));

        return response()->json($result);
    }
}
