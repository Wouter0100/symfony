<?php

/*
 * This file is part of the Symfony package.
 *
 * (c) Fabien Potencier <fabien@symfony.com>
 *
 * For the full copyright and license information, please view the LICENSE
 * file that was distributed with this source code.
 */

namespace Symfony\Component\Messenger\Bridge\Amqp\Transport;

use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\LogicException;
use Symfony\Component\Messenger\Exception\MessageDecodingFailedException;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Receiver\ListableReceiverInterface;
use Symfony\Component\Messenger\Transport\Receiver\MessageCountAwareInterface;
use Symfony\Component\Messenger\Transport\Receiver\QueueReceiverInterface;
use Symfony\Component\Messenger\Transport\Serialization\PhpSerializer;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

/**
 * Symfony Messenger receiver to get messages from AMQP brokers using PHP's AMQP extension.
 *
 * @author Samuel Roze <samuel.roze@gmail.com>
 */
class AmqpReceiver implements ListableReceiverInterface, QueueReceiverInterface, MessageCountAwareInterface
{
    private SerializerInterface $serializer;

    public function __construct(
        private Connection $connection,
        ?SerializerInterface $serializer = null,
    ) {
        $this->serializer = $serializer ?? new PhpSerializer();
    }

    public function get(): iterable
    {
        yield from $this->getFromQueues($this->connection->getQueueNames());
    }

    public function getFromQueues(array $queueNames): iterable
    {
        foreach ($queueNames as $queueName) {
            yield from $this->getEnvelope($queueName);
        }
    }

    private function getEnvelope(string $queueName): iterable
    {
        try {
            $amqpEnvelope = $this->connection->get($queueName);
        } catch (\AMQPConnectionException) {
            // Try to reconnect once to accommodate need for one of the nodes in cluster needing to stop serving the
            // traffic. This may happen for example when one of the nodes in cluster is going into maintenance node.
            // see https://github.com/php-amqplib/php-amqplib/issues/1161
            try {
                $this->connection->queue($queueName)->getConnection()->reconnect();
                $amqpEnvelope = $this->connection->get($queueName);
            } catch (\AMQPException $exception) {
                throw new TransportException($exception->getMessage(), 0, $exception);
            }
        } catch (\AMQPException $exception) {
            throw new TransportException($exception->getMessage(), 0, $exception);
        }

        if (null === $amqpEnvelope) {
            return;
        }

        try {
            $envelope = $this->decodeAmqpEnvelope($amqpEnvelope, $queueName);
        } catch (MessageDecodingFailedException $exception) {
            // invalid message of some type
            $this->rejectAmqpEnvelope($amqpEnvelope, $queueName);

            throw $exception;
        }

        yield $envelope;
    }

    private function decodeAmqpEnvelope(\AMQPEnvelope $amqpEnvelope, string $queueName): Envelope
    {
        $body = $amqpEnvelope->getBody();

        $envelope = $this->serializer->decode([
            'body' => false === $body ? '' : $body, // workaround https://github.com/pdezwart/php-amqp/issues/351
            'headers' => $amqpEnvelope->getHeaders(),
        ]);

        if (null !== $amqpEnvelope->getMessageId()) {
            $envelope = $envelope
                ->withoutAll(TransportMessageIdStamp::class)
                ->with(new TransportMessageIdStamp($amqpEnvelope->getMessageId()));
        }

        return $envelope->with(new AmqpReceivedStamp($amqpEnvelope, $queueName));
    }

    public function ack(Envelope $envelope): void
    {
        try {
            $stamp = $this->findAmqpStamp($envelope);

            $this->connection->ack($stamp->getAmqpEnvelope(), $stamp->getQueueName());
        } catch (\AMQPConnectionException) {
            try {
                $stamp = $this->findAmqpStamp($envelope);

                $this->connection->queue($stamp->getQueueName())->getConnection()->reconnect();
                $this->connection->ack($stamp->getAmqpEnvelope(), $stamp->getQueueName());
            } catch (\AMQPException $exception) {
                throw new TransportException($exception->getMessage(), 0, $exception);
            }
        } catch (\AMQPException $exception) {
            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    public function reject(Envelope $envelope): void
    {
        $stamp = $this->findAmqpStamp($envelope);

        $this->rejectAmqpEnvelope(
            $stamp->getAmqpEnvelope(),
            $stamp->getQueueName()
        );
    }

    public function getMessageCount(): int
    {
        try {
            return $this->connection->countMessagesInQueues();
        } catch (\AMQPException $exception) {
            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    /**
     * Lists messages currently in the configured AMQP queues.
     *
     * Because AMQP does not natively support browsing a queue without
     * consuming messages, this implementation pulls each message via
     * "basic.get" and leaves it unacknowledged. The yielded envelopes carry an
     * {@see AmqpReceivedStamp} whose delivery tag is still valid, so the
     * caller can subsequently call {@see ack()} or {@see reject()} on them
     * (this is what {@see \Symfony\Component\Messenger\Command\FailedMessagesRemoveCommand}
     * and {@see \Symfony\Component\Messenger\Command\FailedMessagesRetryCommand} rely on).
     *
     * Any messages that remain unacknowledged when the AMQP connection closes
     * are automatically requeued by the broker, so listing without acting on
     * the messages is non-destructive.
     *
     * Note: while the listing is in progress the consumed messages are
     * temporarily invisible to other consumers (they are in the
     * "unacknowledged" state) and the queue's approximate message count will
     * appear to drop. They become available again once this receiver closes
     * its channel/connection.
     */
    public function all(?int $limit = null): iterable
    {
        $count = 0;

        foreach ($this->connection->getQueueNames() as $queueName) {
            while (null === $limit || $count < $limit) {
                try {
                    $amqpEnvelope = $this->connection->get($queueName);
                } catch (\AMQPException $exception) {
                    throw new TransportException($exception->getMessage(), 0, $exception);
                }

                if (null === $amqpEnvelope) {
                    break;
                }

                try {
                    $envelope = $this->decodeAmqpEnvelope($amqpEnvelope, $queueName);
                } catch (MessageDecodingFailedException $exception) {
                    // The message cannot be decoded; reject it without requeue
                    // to mirror the behavior of get().
                    $this->rejectAmqpEnvelope($amqpEnvelope, $queueName);

                    throw $exception;
                }

                ++$count;
                yield $envelope;
            }
        }
    }

    /**
     * Looks up a message by its AMQP message_id across the configured queues.
     *
     * The matched message is left unacknowledged, so the caller can act on it
     * with {@see ack()} or {@see reject()}. Non-matching messages encountered
     * during the search are requeued via "basic.nack" with the requeue flag,
     * so the queue contents are preserved.
     *
     * Only messages whose producer set an AMQP message_id can be found by id;
     * messages without a message_id will not match.
     */
    public function find(mixed $id): ?Envelope
    {
        if (null === $id) {
            return null;
        }

        $id = (string) $id;

        foreach ($this->connection->getQueueNames() as $queueName) {
            try {
                $queueSize = $this->connection->countMessagesInQueue($queueName);
            } catch (\AMQPException $exception) {
                throw new TransportException($exception->getMessage(), 0, $exception);
            }

            $seen = [];
            for ($i = 0; $i < $queueSize; ++$i) {
                try {
                    $amqpEnvelope = $this->connection->get($queueName);
                } catch (\AMQPException $exception) {
                    throw new TransportException($exception->getMessage(), 0, $exception);
                }

                if (null === $amqpEnvelope) {
                    break;
                }

                if ($id === $amqpEnvelope->getMessageId()) {
                    return $this->decodeAmqpEnvelope($amqpEnvelope, $queueName);
                }

                $key = $this->getEnvelopeIdentity($amqpEnvelope);
                $this->requeueAmqpEnvelope($amqpEnvelope, $queueName);

                if (isset($seen[$key])) {
                    // we've cycled through the queue without a match — move on to the next queue
                    break;
                }
                $seen[$key] = true;
            }
        }

        return null;
    }

    private function requeueAmqpEnvelope(\AMQPEnvelope $amqpEnvelope, string $queueName): void
    {
        try {
            $this->connection->nack($amqpEnvelope, $queueName, \AMQP_REQUEUE);
        } catch (\AMQPException $exception) {
            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    private function getEnvelopeIdentity(\AMQPEnvelope $amqpEnvelope): string
    {
        if (null !== $messageId = $amqpEnvelope->getMessageId()) {
            return 'id:'.$messageId;
        }

        $body = $amqpEnvelope->getBody();

        return 'hash:'.hash('xxh128', (false === $body ? '' : $body).'|'.serialize($amqpEnvelope->getHeaders()));
    }

    private function rejectAmqpEnvelope(\AMQPEnvelope $amqpEnvelope, string $queueName): void
    {
        try {
            $this->connection->nack($amqpEnvelope, $queueName, \AMQP_NOPARAM);
        } catch (\AMQPConnectionException) {
            try {
                $this->connection->queue($queueName)->getConnection()->reconnect();
                $this->connection->nack($amqpEnvelope, $queueName, \AMQP_NOPARAM);
            } catch (\AMQPException $exception) {
                throw new TransportException($exception->getMessage(), 0, $exception);
            }
        } catch (\AMQPException $exception) {
            throw new TransportException($exception->getMessage(), 0, $exception);
        }
    }

    private function findAmqpStamp(Envelope $envelope): AmqpReceivedStamp
    {
        $amqpReceivedStamp = $envelope->last(AmqpReceivedStamp::class);
        if (null === $amqpReceivedStamp) {
            throw new LogicException('No "AmqpReceivedStamp" stamp found on the Envelope.');
        }

        return $amqpReceivedStamp;
    }
}
