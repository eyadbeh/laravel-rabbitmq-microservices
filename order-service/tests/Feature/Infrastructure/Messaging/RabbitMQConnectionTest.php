<?php

namespace Tests\Feature\Infrastructure\Messaging;

use App\Infrastructure\Messaging\RabbitMQConnection;
use Tests\TestCase;

/**
 * Integration tests for RabbitMQ connection management.
 *
 * These tests require a running RabbitMQ instance.
 */
class RabbitMQConnectionTest extends TestCase
{
    public function test_it_connects_from_config(): void
    {
        $connection = RabbitMQConnection::fromConfig();

        $this->assertFalse($connection->isConnected(), 'Should not connect until get() is called');

        $amqp = $connection->get();

        $this->assertTrue($connection->isConnected());
        $this->assertTrue($amqp->isConnected());

        $connection->disconnect();

        $this->assertFalse($connection->isConnected());
    }

    public function test_it_reuses_the_same_connection(): void
    {
        $connection = RabbitMQConnection::fromConfig();

        $first = $connection->get();
        $second = $connection->get();

        $this->assertSame($first, $second, 'Should reuse the same connection instance');

        $connection->disconnect();
    }

    public function test_it_reconnects_after_disconnect(): void
    {
        $connection = RabbitMQConnection::fromConfig();

        $first = $connection->get();
        $connection->disconnect();

        $this->assertFalse($connection->isConnected());

        $second = $connection->get();

        $this->assertTrue($connection->isConnected());
        $this->assertNotSame($first, $second, 'Should create a new connection after disconnect');

        $connection->disconnect();
    }
}
