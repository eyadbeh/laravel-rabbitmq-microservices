<?php

namespace App\Infrastructure\Messaging;

use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Exception\AMQPConnectionClosedException;
use PhpAmqpLib\Exception\AMQPIOException;
use Illuminate\Support\Facades\Log;

/**
 * Manages a single reusable RabbitMQ connection per process.
 *
 * Uses lazy initialization — the connection is only opened when first needed.
 * Provides automatic reconnection on failure with configurable retries.
 */
class RabbitMQConnection
{
    private ?AMQPStreamConnection $connection = null;

    private int $maxRetries = 3;
    private int $retryDelayMs = 1000;

    public function __construct(
        private readonly string $host,
        private readonly int    $port,
        private readonly string $user,
        private readonly string $password,
        private readonly string $vhost,
    ) {}

    /**
     * Create an instance from Laravel config.
     */
    public static function fromConfig(): static
    {
        $config = config('services.rabbitmq');

        return new static(
            host:     $config['host'],
            port:     $config['port'],
            user:     $config['user'],
            password: $config['password'],
            vhost:    $config['vhost'],
        );
    }

    /**
     * Get or create the AMQP connection.
     *
     * Automatically reconnects if the connection was closed or lost.
     */
    public function get(): AMQPStreamConnection
    {
        if ($this->connection !== null && $this->connection->isConnected()) {
            return $this->connection;
        }

        $this->connection = $this->connect();

        return $this->connection;
    }

    /**
     * Close the connection gracefully.
     */
    public function disconnect(): void
    {
        if ($this->connection !== null && $this->connection->isConnected()) {
            try {
                $this->connection->close();
            } catch (\Throwable $e) {
                Log::warning('RabbitMQ: Error closing connection', [
                    'error' => $e->getMessage(),
                ]);
            }
        }

        $this->connection = null;
    }

    /**
     * Check whether the connection is currently alive.
     */
    public function isConnected(): bool
    {
        return $this->connection !== null && $this->connection->isConnected();
    }

    /**
     * Attempt to establish an AMQP connection with retries.
     */
    private function connect(): AMQPStreamConnection
    {
        $lastException = null;

        for ($attempt = 1; $attempt <= $this->maxRetries; $attempt++) {
            try {
                Log::info('RabbitMQ: Connecting', [
                    'host'    => $this->host,
                    'port'    => $this->port,
                    'vhost'   => $this->vhost,
                    'attempt' => $attempt,
                ]);

                $connection = new AMQPStreamConnection(
                    host:               $this->host,
                    port:               $this->port,
                    user:               $this->user,
                    password:           $this->password,
                    vhost:              $this->vhost,
                    connection_timeout: 10.0,
                    read_write_timeout: 30.0,
                    heartbeat:          15,
                );

                Log::info('RabbitMQ: Connected successfully');

                return $connection;

            } catch (AMQPConnectionClosedException|AMQPIOException|\Exception $e) {
                $lastException = $e;

                Log::warning('RabbitMQ: Connection attempt failed', [
                    'attempt' => $attempt,
                    'max'     => $this->maxRetries,
                    'error'   => $e->getMessage(),
                ]);

                if ($attempt < $this->maxRetries) {
                    usleep($this->retryDelayMs * 1000);
                }
            }
        }

        throw new \RuntimeException(
            "RabbitMQ: Failed to connect after {$this->maxRetries} attempts: "
            . $lastException?->getMessage(),
            previous: $lastException,
        );
    }
}
