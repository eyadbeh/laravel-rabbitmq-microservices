<?php

namespace Tests\Feature\Infrastructure\Messaging;

use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Messaging\RabbitMQPublisher;
use PhpAmqpLib\Message\AMQPMessage;
use Tests\TestCase;

/**
 * Integration tests for RabbitMQ publisher with confirms and DLQ routing.
 *
 * These tests require a running RabbitMQ instance with topology already set up.
 * Run `php artisan rabbitmq:setup` before running these tests.
 */
class RabbitMQPublisherTest extends TestCase
{
    private RabbitMQConnection $connection;
    private RabbitMQPublisher $publisher;

    protected function setUp(): void
    {
        parent::setUp();

        $this->connection = RabbitMQConnection::fromConfig();
        $this->publisher = new RabbitMQPublisher($this->connection);
    }

    protected function tearDown(): void
    {
        $this->publisher->close();
        $this->purgeTestQueues();
        $this->connection->disconnect();

        parent::tearDown();
    }

    public function test_it_publishes_to_orders_exchange_with_confirm(): void
    {
        $payload = [
            'event_id'    => 'evt_ord_crt_test_' . uniqid(),
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'   => 999,
                'product_id' => 50,
                'quantity'   => 2,
            ],
        ];

        $result = $this->publisher->publish(
            exchange:   'orders_exchange',
            routingKey: 'order.created',
            payload:    $payload,
        );

        $this->assertTrue($result, 'Publisher should return true on broker confirm');

        // Verify the message arrived in the queue
        $channel = $this->connection->get()->channel();
        $message = $channel->basic_get('orders_queue');

        $this->assertNotNull($message, 'Message should be in orders_queue');

        $decoded = json_decode($message->getBody(), true);
        $this->assertSame($payload['event_id'], $decoded['event_id']);
        $this->assertSame('order.created', $decoded['event']);
        $this->assertSame(999, $decoded['data']['order_id']);

        // Verify persistent delivery mode
        $this->assertSame(
            AMQPMessage::DELIVERY_MODE_PERSISTENT,
            $message->get('delivery_mode'),
        );

        $channel->basic_ack($message->getDeliveryTag());
        $channel->close();
    }

    public function test_it_publishes_to_inventory_events_exchange_reserved(): void
    {
        $payload = [
            'event_id'       => 'evt_inv_res_test_' . uniqid(),
            'event'          => 'inventory.reserved',
            'occurred_at'    => now()->toISOString(),
            'version'        => 1,
            'correlation_id' => 'evt_ord_crt_1_abc',
            'data'           => [
                'order_id'        => 1,
                'product_id'      => 50,
                'quantity'        => 2,
                'remaining_stock' => 98,
            ],
        ];

        $result = $this->publisher->publish(
            exchange:   'inventory_events_exchange',
            routingKey: 'inventory.reserved',
            payload:    $payload,
        );

        $this->assertTrue($result);

        // Verify the message arrived in the inventory_results_queue
        $channel = $this->connection->get()->channel();
        $message = $channel->basic_get('inventory_results_queue');

        $this->assertNotNull($message, 'Message should be in inventory_results_queue');

        $decoded = json_decode($message->getBody(), true);
        $this->assertSame('inventory.reserved', $decoded['event']);

        $channel->basic_ack($message->getDeliveryTag());
        $channel->close();
    }

    public function test_it_publishes_to_inventory_events_exchange_rejected(): void
    {
        $payload = [
            'event_id'       => 'evt_inv_rej_test_' . uniqid(),
            'event'          => 'inventory.rejected',
            'occurred_at'    => now()->toISOString(),
            'version'        => 1,
            'correlation_id' => 'evt_ord_crt_2_abc',
            'data'           => [
                'order_id'   => 2,
                'product_id' => 52,
                'quantity'   => 5,
                'reason'     => 'insufficient_stock',
            ],
        ];

        $result = $this->publisher->publish(
            exchange:   'inventory_events_exchange',
            routingKey: 'inventory.rejected',
            payload:    $payload,
        );

        $this->assertTrue($result);

        // Verify the message arrived in the SAME inventory_results_queue
        $channel = $this->connection->get()->channel();
        $message = $channel->basic_get('inventory_results_queue');

        $this->assertNotNull($message, 'Rejected event should also arrive in inventory_results_queue');

        $decoded = json_decode($message->getBody(), true);
        $this->assertSame('inventory.rejected', $decoded['event']);
        $this->assertSame('insufficient_stock', $decoded['data']['reason']);

        $channel->basic_ack($message->getDeliveryTag());
        $channel->close();
    }

    public function test_mandatory_publish_throws_when_no_queue_bound(): void
    {
        $payload = [
            'event_id' => 'evt_unroutable_' . uniqid(),
            'event'    => 'nonexistent.event',
            'version'  => 1,
            'data'     => [],
        ];

        $this->expectException(\RuntimeException::class);
        $this->expectExceptionMessage('unroutable');

        // Publishing to orders_exchange with a routing key that has no binding
        $this->publisher->publish(
            exchange:   'orders_exchange',
            routingKey: 'nonexistent.routing.key',
            payload:    $payload,
        );
    }

    public function test_message_has_correct_properties(): void
    {
        $eventId = 'evt_props_test_' . uniqid();
        $payload = [
            'event_id'    => $eventId,
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => ['order_id' => 100, 'product_id' => 50, 'quantity' => 1],
        ];

        $this->publisher->publish('orders_exchange', 'order.created', $payload);

        $channel = $this->connection->get()->channel();
        $message = $channel->basic_get('orders_queue');

        $this->assertNotNull($message);
        $this->assertSame('application/json', $message->get('content_type'));
        $this->assertSame(AMQPMessage::DELIVERY_MODE_PERSISTENT, $message->get('delivery_mode'));
        $this->assertSame($eventId, $message->get('message_id'));

        $channel->basic_ack($message->getDeliveryTag());
        $channel->close();
    }

    public function test_nacked_message_goes_to_dlq(): void
    {
        $payload = [
            'event_id'    => 'evt_dlq_test_' . uniqid(),
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => ['order_id' => 777, 'product_id' => 50, 'quantity' => 1],
        ];

        $this->publisher->publish('orders_exchange', 'order.created', $payload);

        // Get and NACK the message (simulating a consumer failure)
        $channel = $this->connection->get()->channel();
        $message = $channel->basic_get('orders_queue');
        $this->assertNotNull($message);

        // NACK without requeue — should go to DLX → DLQ
        $channel->basic_nack($message->getDeliveryTag(), false, false);

        // Small delay for the message to route through DLX
        usleep(100_000);

        // Verify the message is now in the DLQ
        $dlqMessage = $channel->basic_get('orders_dlq');
        $this->assertNotNull($dlqMessage, 'NACKed message should be in orders_dlq');

        $decoded = json_decode($dlqMessage->getBody(), true);
        $this->assertSame($payload['event_id'], $decoded['event_id']);

        $channel->basic_ack($dlqMessage->getDeliveryTag());
        $channel->close();
    }

    public function test_inventory_nacked_message_goes_to_dlq(): void
    {
        $payload = [
            'event_id'    => 'evt_inv_dlq_test_' . uniqid(),
            'event'       => 'inventory.reserved',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => ['order_id' => 888],
        ];

        $this->publisher->publish('inventory_events_exchange', 'inventory.reserved', $payload);

        $channel = $this->connection->get()->channel();
        $message = $channel->basic_get('inventory_results_queue');
        $this->assertNotNull($message);

        // NACK → DLX → DLQ
        $channel->basic_nack($message->getDeliveryTag(), false, false);
        usleep(100_000);

        $dlqMessage = $channel->basic_get('inventory_events_dlq');
        $this->assertNotNull($dlqMessage, 'NACKed inventory message should be in inventory_events_dlq');

        $decoded = json_decode($dlqMessage->getBody(), true);
        $this->assertSame($payload['event_id'], $decoded['event_id']);

        $channel->basic_ack($dlqMessage->getDeliveryTag());
        $channel->close();
    }

    /**
     * Purge all queues to ensure test isolation.
     */
    private function purgeTestQueues(): void
    {
        try {
            $channel = $this->connection->get()->channel();
            $channel->queue_purge('orders_queue');
            $channel->queue_purge('orders_dlq');
            $channel->queue_purge('inventory_results_queue');
            $channel->queue_purge('inventory_events_dlq');
            $channel->close();
        } catch (\Throwable) {
            // Ignore errors during cleanup
        }
    }
}
