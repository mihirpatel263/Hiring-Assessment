# Part 3: Prompt Preparation Document

**Selected PR:** #217 — Add lightweight batching interface to AIOKafkaProducer
**Repository:** aio-libs/aiokafka (https://github.com/aio-libs/aiokafka)

---

## 3.1.1 Repository Context

aiokafka is a Python library that lets you talk to Apache Kafka using asyncio. Kafka itself is a distributed message queue used in event-driven architectures, data pipelines, and microservice communication. The problem aiokafka solves is that Kafka's wire protocol is synchronous per connection, which conflicts badly with Python's async model. Most Kafka clients in Python relied on threads to work around this. aiokafka gets rid of the threads entirely by rewriting the network layer as non-blocking async code, so everything runs inside the event loop.

The library has two main pieces. AIOKafkaProducer is for publishing messages to Kafka topics. Internally it buffers outgoing records into batches using a MessageAccumulator, and a background Sender coroutine picks those batches up and ships them to the right brokers. AIOKafkaConsumer is for reading messages. It issues long-poll fetch requests to brokers and uses a GroupCoordinator to handle consumer group mechanics: joining groups, sending heartbeats, committing offsets.

The people who use this are Python backend engineers who are already running an async stack (something like FastAPI, aiohttp, or Sanic) and need Kafka as a message bus. They want to produce and consume events without introducing thread pools that would complicate their async setup. It covers Kafka brokers from version 0.9 onward, so it works with older installations too, not just modern ones.

The codebase is structured as a producer package and a consumer module, with shared client and coordinator code underneath. Testing relies on pytest with a Docker-based Kafka broker for integration tests.

---

## 3.1.2 Pull Request Description

Before PR #217, users of AIOKafkaProducer had no control over how messages were grouped into record batches. The producer's internal MessageAccumulator handled all of that: it grouped messages by topic-partition, filled BatchBuilder objects until they hit the size limit, and the Sender coroutine dispatched them. Users could configure batch size and linger time, but they could not directly touch a batch or decide when it got sent.

Issue #216 asked for a way to change this. The request was for callers to be able to create a batch themselves, fill it with specific messages, and submit it as a unit to Kafka.

This PR adds two methods to AIOKafkaProducer. `create_batch()` returns an empty BatchBuilder that the caller owns. The caller adds messages with `batch.append(key=..., value=..., timestamp=...)`, which returns the byte size of the record, or zero when the batch is full. Once the batch is ready, `await producer.send_batch(batch, topic, partition=p)` queues it for delivery and returns a Future that resolves to RecordMetadata when Kafka acknowledges receipt.

Before this change, batch boundaries were determined by the accumulator based on timing and size limits. After this change, the caller decides the batch boundary explicitly. `append()` returning zero is the signal to flush and start a new batch, so callers write a simple loop: append until zero, then send and create a fresh batch.

The PR also makes a few internal improvements along the way. BatchBuilder gets `size()` and `record_count()` methods. MessageBatch gets a single batch-level Future so callers do not need to track individual per-message futures. The `wait_drain()` and `wait_deliver()` methods get an optional timeout parameter.

---

## 3.1.3 Acceptance Criteria

When `producer.create_batch()` is called on a running producer, the returned BatchBuilder must have `record_count()` equal to zero, `size()` equal to zero, and must not be in a closed state.

When `batch.append(key=k, value=v, timestamp=None)` is called on a non-full batch, it must return a positive integer equal to the byte size of the serialized record, and `batch.record_count()` must go up by one.

When `batch.append()` is called on a batch that has already reached max_batch_size, it must return zero and leave both `record_count()` and `size()` unchanged.

When `await producer.send_batch(batch, topic, partition=p)` is called with a batch that has at least one record, it must return a Future that resolves to a RecordMetadata object with the correct topic, the correct partition, and a non-negative offset that matches the Kafka broker's acknowledged offset.

When `producer.stop()` has been called and `send_batch()` is subsequently called, it must raise ProducerClosed immediately rather than hanging or silently dropping the batch.

When the very first message appended to an empty batch is larger than max_batch_size, `batch.append()` must still return a non-zero value. Kafka allows single-record batches that exceed the configured size limit, so rejecting the first record would break valid use cases.

When a second message would push a batch over max_batch_size and the batch already contains at least one record, `batch.append()` must return zero for that message.

When `send_batch()` is called for a partition whose queue already has a pending batch and the wait exceeds the timeout, the call must raise KafkaTimeoutError rather than blocking indefinitely.

---

## 3.1.4 Edge Cases

**Oversized single message as the first record**

Kafka brokers accept a single message that is larger than max_batch_size as long as it is the only record in the batch. The BatchBuilder.append() logic needs to handle this by always accepting the first append regardless of size, while returning zero for any subsequent append that would push the batch over the limit. A naive size check before the first record would silently reject valid single-record batches that producers legitimately need to send.

**send_batch() called after producer.stop()**

If the producer is stopped between `create_batch()` and `send_batch()`, the MessageAccumulator will have been closed and flushed. The `add_batch()` coroutine checks `self._closed` at the top and raises ProducerClosed. The test needs to confirm this exception actually propagates through `send_batch()` rather than getting swallowed or causing the coroutine to hang on the partition drain wait.

**Concurrent batch submissions to the same partition**

The accumulator only allows one pending batch per topic-partition at a time. If a second `send_batch()` call comes in for the same partition while the first batch is still waiting to be drained by the Sender, `add_batch()` must wait using `wait_drain(timeout)` instead of an unbounded wait. If the timeout expires before the first batch drains, KafkaTimeoutError must be raised. The test covers this by setting a very short timeout and verifying the exception fires, then separately verifies that a second batch eventually succeeds once drain happens via `loop.call_later`.

**Calling append() after the batch has been submitted**

Once send_batch() is called with a BatchBuilder, the builder gets closed internally during the add_batch flow. Any further `append()` calls on that builder must return zero without corrupting the already-serialized buffer. This prevents callers from accidentally mutating a batch that is already in flight toward the broker.

---

## 3.1.5 Initial Prompt

```
You are implementing a feature for aiokafka, an asyncio-based Apache Kafka
client library for Python. The repository is at https://github.com/aio-libs/aiokafka.

Background

aiokafka provides AIOKafkaProducer and AIOKafkaConsumer classes that
communicate with Kafka brokers using non-blocking sockets inside Python's
asyncio event loop. The producer uses a MessageAccumulator
(aiokafka/producer/message_accumulator.py) that buffers outgoing messages
into BatchBuilder instances organized by TopicPartition. A background Sender
coroutine drains these batches to brokers. Right now all of this is internal
to the producer. Callers can only use producer.send() or
producer.send_and_wait() to submit one message at a time.

What to implement

Add a lightweight batching interface to AIOKafkaProducer so callers can:

1. Create an empty BatchBuilder via producer.create_batch().
2. Fill it manually with batch.append(key=..., value=..., timestamp=...),
   which returns the byte size of the added record or 0 if the batch is full.
3. Submit the completed batch via await producer.send_batch(batch, topic,
   partition=<int>), which returns an asyncio.Future that resolves to
   RecordMetadata when the broker acknowledges delivery.

This resolves https://github.com/aio-libs/aiokafka/issues/216.

Files to change

aiokafka/producer/message_accumulator.py
  Add close(), size(), and record_count() methods to BatchBuilder.
  Add a _buffer field to BatchBuilder to cache the serialized BytesIO
    after close() is called.
  Add create_builder() factory method to MessageAccumulator.
  Add add_batch(builder, tp, timeout) coroutine to MessageAccumulator.
    It should wait for the partition queue to free up or raise
    KafkaTimeoutError if timeout expires.
  Add a batch-level self.future to MessageBatch so callers can await
    delivery of the whole batch with one future.
  Refactor done() to resolve both per-message and batch futures using
    a shared _set_future() helper.
  Add optional timeout parameter to wait_drain() and wait_deliver().

aiokafka/producer/producer.py
  Add create_batch() that delegates to
    self._message_accumulator.create_builder().
  Add send_batch(batch, topic, *, partition) coroutine that resolves the
    partition, builds a TopicPartition, calls add_batch(), and returns
    msg_batch.future.

examples/batch_produce.py (new file)
  Show the create, append, send_batch loop with a real producer.

tests/test_message_accumulator.py
  test_message_batch_builder_basic: verify BatchBuilder state transitions,
    append increments count and size, close sets buffer, append after close
    returns 0.
  test_add_batch_builder: verify one batch per TP limit, KafkaTimeoutError
    on full queue with short timeout, and successful second add after drain
    via loop.call_later.

tests/test_producer.py
  test_producer_send_batch: full integration test against a live Kafka broker.
    Verify batch fills to capacity, send_batch resolves to correct
    RecordMetadata with right offset, oversized first message is accepted,
    oversized non-first message returns 0, and send_batch after producer.stop()
    raises ProducerClosed.

Acceptance criteria

create_batch() returns a BatchBuilder with record_count() == 0.
batch.append() returns positive size on success and 0 when full.
The first append to an empty batch always succeeds regardless of max_batch_size.
send_batch() after producer.stop() raises ProducerClosed immediately.
add_batch() raises KafkaTimeoutError if timeout expires waiting for queue slot.
All existing tests continue to pass without modification.

Edge cases to handle

Batch is full (append returns 0): the caller creates a new batch. Do not
  raise an exception.
Oversized first message: always accept it, even if it exceeds max_batch_size.
Producer closed before send_batch: raise ProducerClosed.
Timeout on partition queue wait: raise KafkaTimeoutError.
append() after batch submitted: return 0, do not modify the buffer.

Testing notes

Unit tests in test_message_accumulator.py must not need a running Kafka
instance. Use mock cluster metadata.
Integration tests in test_producer.py must use the existing
KafkaIntegrationTestCase harness and @run_until_complete decorator.
All code must pass the existing flake8 rules.

Do not refactor anything outside the files listed above.
```

---

I declare that all written content in this assessment is my own work, created without the use of AI language models or automated writing tools. All technical analysis and documentation reflects my personal understanding and has been written in my own words.
