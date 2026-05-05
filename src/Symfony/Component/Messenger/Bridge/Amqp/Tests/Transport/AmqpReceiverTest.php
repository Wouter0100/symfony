<?php

/*
 * This file is part of the Symfony package.
 *
 * (c) Fabien Potencier <fabien@symfony.com>
 *
 * For the full copyright and license information, please view the LICENSE
 * file that was distributed with this source code.
 */

namespace Symfony\Component\Messenger\Bridge\Amqp\Tests\Transport;

use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Messenger\Bridge\Amqp\Tests\Fixtures\DummyMessage;
use Symfony\Component\Messenger\Bridge\Amqp\Transport\AmqpReceivedStamp;
use Symfony\Component\Messenger\Bridge\Amqp\Transport\AmqpReceiver;
use Symfony\Component\Messenger\Bridge\Amqp\Transport\Connection;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\TransportMessageIdStamp;
use Symfony\Component\Messenger\Transport\Serialization\Serializer;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;
use Symfony\Component\Serializer as SerializerComponent;
use Symfony\Component\Serializer\Encoder\JsonEncoder;
use Symfony\Component\Serializer\Normalizer\ArrayDenormalizer;
use Symfony\Component\Serializer\Normalizer\DateTimeNormalizer;
use Symfony\Component\Serializer\Normalizer\ObjectNormalizer;

#[RequiresPhpExtension('amqp')]
class AmqpReceiverTest extends TestCase
{
    public function testItReturnsTheDecodedMessageToTheHandler()
    {
        $serializer = new Serializer(
            new SerializerComponent\Serializer([new ObjectNormalizer()], ['json' => new JsonEncoder()])
        );

        $amqpEnvelope = $this->createAMQPEnvelope();
        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueName']);
        $connection->expects($this->once())->method('get')->with('queueName')->willReturn($amqpEnvelope);

        $receiver = new AmqpReceiver($connection, $serializer);
        $actualEnvelopes = iterator_to_array($receiver->get());
        $this->assertCount(1, $actualEnvelopes);
        $this->assertEquals(new DummyMessage('Hi'), $actualEnvelopes[0]->getMessage());
    }

    public function testItThrowsATransportExceptionIfItCannotAcknowledgeMessage()
    {
        $this->expectException(TransportException::class);
        $serializer = $this->createStub(SerializerInterface::class);
        $amqpEnvelope = $this->createAMQPEnvelope();
        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueName']);
        $connection->expects($this->once())->method('ack')->with($amqpEnvelope, 'queueName')->willThrowException(new \AMQPException());

        $receiver = new AmqpReceiver($connection, $serializer);
        $receiver->ack(new Envelope(new \stdClass(), [new AmqpReceivedStamp($amqpEnvelope, 'queueName')]));
    }

    public function testItThrowsATransportExceptionIfItCannotRejectMessage()
    {
        $this->expectException(TransportException::class);
        $serializer = $this->createStub(SerializerInterface::class);
        $amqpEnvelope = $this->createAMQPEnvelope();
        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueName']);
        $connection->expects($this->once())->method('nack')->with($amqpEnvelope, 'queueName', \AMQP_NOPARAM)->willThrowException(new \AMQPException());

        $receiver = new AmqpReceiver($connection, $serializer);
        $receiver->reject(new Envelope(new \stdClass(), [new AmqpReceivedStamp($amqpEnvelope, 'queueName')]));
    }

    public function testTransportMessageIdStampIsCreatedWhenMessageIdIsSet()
    {
        $serializer = new Serializer(
            new SerializerComponent\Serializer([new DateTimeNormalizer(), new ArrayDenormalizer(), new ObjectNormalizer()], ['json' => new JsonEncoder()])
        );

        $id = '01946fcb-4bcb-7aa7-9727-dac1c0374443';
        $amqpEnvelope = $this->createAMQPEnvelope($id);

        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueName']);
        $connection->expects($this->once())->method('get')->with('queueName')->willReturn($amqpEnvelope);

        $receiver = new AmqpReceiver($connection, $serializer);
        $actualEnvelopes = iterator_to_array($receiver->get());
        $this->assertCount(1, $actualEnvelopes);

        /** @var Envelope $actualEnvelope */
        $actualEnvelope = $actualEnvelopes[0];
        $this->assertEquals(new DummyMessage('Hi'), $actualEnvelope->getMessage());

        /** @var AmqpReceivedStamp $amqpReceivedStamp */
        $amqpReceivedStamp = $actualEnvelope->last(AmqpReceivedStamp::class);
        $this->assertNotNull($amqpReceivedStamp);
        $this->assertSame($amqpEnvelope->getBody(), $amqpReceivedStamp->getAmqpEnvelope()->getBody());
        $this->assertSame($amqpEnvelope->getHeaders(), $amqpReceivedStamp->getAmqpEnvelope()->getHeaders());
        $this->assertSame($amqpEnvelope->getMessageId(), $amqpReceivedStamp->getAmqpEnvelope()->getMessageId());

        /** @var TransportMessageIdStamp $transportMessageIdStamp */
        $transportMessageIdStamp = $actualEnvelope->last(TransportMessageIdStamp::class);
        $this->assertNotNull($transportMessageIdStamp);
        $this->assertSame($id, $transportMessageIdStamp->getId());
    }

    public function testTransportMessageIdStampIsNotCreatedWhenMessageIdIsNotSet()
    {
        $serializer = new Serializer(
            new SerializerComponent\Serializer([new DateTimeNormalizer(), new ArrayDenormalizer(), new ObjectNormalizer()], ['json' => new JsonEncoder()])
        );

        $amqpEnvelope = $this->createAMQPEnvelope();

        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueName']);
        $connection->expects($this->once())->method('get')->with('queueName')->willReturn($amqpEnvelope);

        $receiver = new AmqpReceiver($connection, $serializer);
        $actualEnvelopes = iterator_to_array($receiver->get());
        $this->assertCount(1, $actualEnvelopes);

        /** @var Envelope $actualEnvelope */
        $actualEnvelope = $actualEnvelopes[0];
        $this->assertEquals(new DummyMessage('Hi'), $actualEnvelope->getMessage());

        /** @var AmqpReceivedStamp $amqpReceivedStamp */
        $amqpReceivedStamp = $actualEnvelope->last(AmqpReceivedStamp::class);
        $this->assertNotNull($amqpReceivedStamp);
        $this->assertSame($amqpEnvelope->getBody(), $amqpReceivedStamp->getAmqpEnvelope()->getBody());
        $this->assertSame($amqpEnvelope->getHeaders(), $amqpReceivedStamp->getAmqpEnvelope()->getHeaders());
        $this->assertSame($amqpEnvelope->getMessageId(), $amqpReceivedStamp->getAmqpEnvelope()->getMessageId());

        /** @var TransportMessageIdStamp $transportMessageIdStamp */
        $transportMessageIdStamp = $actualEnvelope->last(TransportMessageIdStamp::class);
        $this->assertNull($transportMessageIdStamp);
    }

    public function testAllReturnsAllMessagesAcrossQueuesWithoutAcking()
    {
        $serializer = new Serializer(
            new SerializerComponent\Serializer([new ObjectNormalizer()], ['json' => new JsonEncoder()])
        );

        $env1 = $this->createAMQPEnvelope('id-1');
        $env2 = $this->createAMQPEnvelope('id-2');
        $env3 = $this->createAMQPEnvelope('id-3');

        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueA', 'queueB']);
        $connection->method('get')->willReturnCallback(static function (string $queueName) use ($env1, $env2, $env3) {
            static $calls = [];
            $calls[$queueName] = ($calls[$queueName] ?? 0) + 1;

            return match (true) {
                'queueA' === $queueName && 1 === $calls[$queueName] => $env1,
                'queueA' === $queueName && 2 === $calls[$queueName] => $env2,
                'queueB' === $queueName && 1 === $calls[$queueName] => $env3,
                default => null,
            };
        });
        $connection->expects($this->never())->method('ack');
        $connection->expects($this->never())->method('nack');

        $receiver = new AmqpReceiver($connection, $serializer);
        $envelopes = iterator_to_array($receiver->all(), false);

        $this->assertCount(3, $envelopes);

        $messageIds = array_map(
            static fn (Envelope $e) => $e->last(TransportMessageIdStamp::class)?->getId(),
            $envelopes,
        );
        $this->assertSame(['id-1', 'id-2', 'id-3'], $messageIds);

        // queue names are correctly captured on the AmqpReceivedStamp
        $queueNames = array_map(
            static fn (Envelope $e) => $e->last(AmqpReceivedStamp::class)->getQueueName(),
            $envelopes,
        );
        $this->assertSame(['queueA', 'queueA', 'queueB'], $queueNames);
    }

    public function testAllRespectsLimitAcrossQueues()
    {
        $serializer = new Serializer(
            new SerializerComponent\Serializer([new ObjectNormalizer()], ['json' => new JsonEncoder()])
        );

        $env1 = $this->createAMQPEnvelope('id-1');
        $env2 = $this->createAMQPEnvelope('id-2');

        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueA', 'queueB']);
        // Only two get() calls are expected since the limit is 2.
        $connection->expects($this->exactly(2))
            ->method('get')
            ->willReturnOnConsecutiveCalls($env1, $env2);

        $receiver = new AmqpReceiver($connection, $serializer);
        $envelopes = iterator_to_array($receiver->all(2), false);

        $this->assertCount(2, $envelopes);
    }

    public function testAllReturnsNothingWhenQueuesAreEmpty()
    {
        $serializer = $this->createStub(SerializerInterface::class);

        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueA']);
        $connection->expects($this->once())->method('get')->with('queueA')->willReturn(null);

        $receiver = new AmqpReceiver($connection, $serializer);

        $this->assertSame([], iterator_to_array($receiver->all(), false));
    }

    public function testAllRejectsUndecodableMessageWithoutRequeue()
    {
        $this->expectException(\Symfony\Component\Messenger\Exception\MessageDecodingFailedException::class);

        $serializer = $this->createMock(SerializerInterface::class);
        $serializer->method('decode')->willThrowException(
            new \Symfony\Component\Messenger\Exception\MessageDecodingFailedException()
        );

        $amqpEnvelope = $this->createAMQPEnvelope('bad-id');

        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueA']);
        $connection->expects($this->once())->method('get')->with('queueA')->willReturn($amqpEnvelope);
        // Decoding failures must reject without requeue (\AMQP_NOPARAM), to mirror get()
        $connection->expects($this->once())->method('nack')->with($amqpEnvelope, 'queueA', \AMQP_NOPARAM);

        $receiver = new AmqpReceiver($connection, $serializer);

        iterator_to_array($receiver->all(), false);
    }

    public function testFindReturnsMatchingEnvelopeAndDoesNotAckIt()
    {
        $serializer = new Serializer(
            new SerializerComponent\Serializer([new ObjectNormalizer()], ['json' => new JsonEncoder()])
        );

        $env1 = $this->createAMQPEnvelope('id-1');
        $env2 = $this->createAMQPEnvelope('id-2');
        $target = $this->createAMQPEnvelope('id-target');

        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueA']);
        $connection->method('countMessagesInQueue')->with('queueA')->willReturn(3);
        $connection->expects($this->exactly(3))
            ->method('get')
            ->with('queueA')
            ->willReturnOnConsecutiveCalls($env1, $env2, $target);

        // Non-matching messages must be requeued; the matching one must not be nacked/acked.
        $nackCalls = [];
        $connection->method('nack')->willReturnCallback(static function ($amqpEnv, $queue, $flags) use (&$nackCalls) {
            $nackCalls[] = [$amqpEnv->getMessageId(), $queue, $flags];

            return true;
        });
        $connection->expects($this->never())->method('ack');

        $receiver = new AmqpReceiver($connection, $serializer);
        $found = $receiver->find('id-target');

        $this->assertNotNull($found);
        $this->assertSame('id-target', $found->last(TransportMessageIdStamp::class)?->getId());
        $this->assertSame($target, $found->last(AmqpReceivedStamp::class)->getAmqpEnvelope());

        $this->assertSame([
            ['id-1', 'queueA', \AMQP_REQUEUE],
            ['id-2', 'queueA', \AMQP_REQUEUE],
        ], $nackCalls);
    }

    public function testFindReturnsNullWhenIdNotFoundInAnyQueue()
    {
        $serializer = new Serializer(
            new SerializerComponent\Serializer([new ObjectNormalizer()], ['json' => new JsonEncoder()])
        );

        $env1 = $this->createAMQPEnvelope('id-1');
        $env2 = $this->createAMQPEnvelope('id-2');

        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueA', 'queueB']);
        $connection->method('countMessagesInQueue')->willReturnMap([
            ['queueA', 1],
            ['queueB', 1],
        ]);
        $connection->method('get')->willReturnOnConsecutiveCalls($env1, $env2);

        // Both non-matching messages should be requeued.
        $connection->expects($this->exactly(2))->method('nack')
            ->with(
                $this->isInstanceOf(\AMQPEnvelope::class),
                $this->callback(static fn ($q) => 'queueA' === $q || 'queueB' === $q),
                \AMQP_REQUEUE,
            );

        $receiver = new AmqpReceiver($connection, $serializer);

        $this->assertNull($receiver->find('does-not-exist'));
    }

    public function testFindReturnsNullForNullId()
    {
        $serializer = $this->createStub(SerializerInterface::class);
        $connection = $this->createMock(Connection::class);
        $connection->expects($this->never())->method('get');
        $connection->expects($this->never())->method('countMessagesInQueue');

        $receiver = new AmqpReceiver($connection, $serializer);

        $this->assertNull($receiver->find(null));
    }

    public function testFindBreaksOnCycleWhenSameMessageReappears()
    {
        // Simulates a queue where nack(requeue) puts the message back at the head:
        // basic.get keeps returning the same message. We must detect this cycle
        // (via the message identity) and stop, instead of looping until the
        // queueSize bound is reached.
        $serializer = new Serializer(
            new SerializerComponent\Serializer([new ObjectNormalizer()], ['json' => new JsonEncoder()])
        );

        $env = $this->createAMQPEnvelope('id-loop');

        $connection = $this->createMock(Connection::class);
        $connection->method('getQueueNames')->willReturn(['queueA']);
        // Pretend the queue holds many messages so the safety loop bound doesn't
        // by itself stop us early; cycle detection must do it.
        $connection->method('countMessagesInQueue')->with('queueA')->willReturn(10);
        $connection->method('get')->willReturn($env);

        // Two nacks expected: one on the first pass (record the message as seen),
        // one on the second pass (requeue the same message before bailing out).
        // Crucially: NOT 10 — i.e. the cycle is detected without exhausting the loop.
        $connection->expects($this->exactly(2))->method('nack')
            ->with($env, 'queueA', \AMQP_REQUEUE);

        $receiver = new AmqpReceiver($connection, $serializer);

        $this->assertNull($receiver->find('not-the-id'));
    }

    private function createAMQPEnvelope(?string $messageId = null): \AMQPEnvelope
    {
        $envelope = $this->createStub(\AMQPEnvelope::class);
        $envelope->method('getBody')->willReturn('{"message": "Hi"}');
        $envelope->method('getHeaders')->willReturn([
            'type' => DummyMessage::class,
        ]);
        $envelope->method('getMessageId')->willReturn($messageId);

        return $envelope;
    }
}
