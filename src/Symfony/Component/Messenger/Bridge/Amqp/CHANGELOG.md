CHANGELOG
=========

7.4
---

 * `AmqpReceiver` and `AmqpTransport` now implement `ListableReceiverInterface`,
   enabling `messenger:failed:show` (and other listable-receiver consumers) to
   be used with AMQP-based failure transports. Listing reads messages with
   `basic.get` and leaves them unacked so the caller can subsequently ack or
   reject them; `find($id)` matches the AMQP `message_id` and requeues the
   non-matching messages it encounters.

7.3
---

 * Add default exchange support

7.1
---

 * Implement the `CloseableTransportInterface` to allow closing the AMQP connection
 * Add option `delay[arguments]` in the transport definition

6.0
---

 * Remove option `prefetch_count`
 * Using invalid options will throw a `LogicException`

5.3
---

 * Deprecated the `prefetch_count` parameter, it has no effect and will be removed in Symfony 6.0.
 * `AmqpReceiver` implements `QueueReceiverInterface` to fetch messages from a specific set of queues.
 * Add ability to distinguish retry and delay actions

5.2.0
-----

 * Add option to confirm message delivery
 * DSN now support AMQPS out-of-the-box.

5.1.0
-----

 * Introduced the AMQP bridge.
 * Deprecated use of invalid options
