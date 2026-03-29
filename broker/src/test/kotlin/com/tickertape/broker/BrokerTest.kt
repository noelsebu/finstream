package com.tickertape.broker

import kotlinx.coroutines.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

private fun event(symbol: String, seqId: Long, price: Double = 100.0) = FinancialEvent(
    eventId = UUID.randomUUID().toString(),
    symbol = symbol,
    price = BigDecimal.valueOf(price),
    volume = null,
    source = "test",
    timestamp = Instant.now(),
    sequenceId = seqId,
    eventType = "PRICE_UPDATE"
)

private fun testBroker(partitions: Int = 8, capacity: Int = 10_000): Broker {
    val b = Broker()
    b.createTopic("events", partitions, capacity)
    return b
}

/** Run a suspending block on Dispatchers.Default with a real-time timeout. */
private fun runReal(timeoutMs: Long = 10_000, block: suspend CoroutineScope.() -> Unit) =
    runBlocking(Dispatchers.Default) { withTimeout(timeoutMs, block) }

class BrokerTest {

    // ── Ordering ──────────────────────────────────────────────────────────────

    @Test
    fun `ordering - same key events arrive in publish order`() = runReal {
        val b = testBroker(partitions = 1)
        val group = b.createConsumerGroup("g1")
        val producer = b.getProducer()
        val count = 1_000
        val received = CopyOnWriteArrayList<Long>()

        val consumerJob = launch {
            group.subscribePartition("events", 0) { received.add(it.sequenceId) }
        }

        repeat(count) { i -> producer.publish("events", "BTC-USD", event("BTC-USD", i.toLong())) }
        while (received.size < count) delay(5)
        consumerJob.cancel()

        assertEquals(count, received.size)
        for (i in 0 until count) assertEquals(i.toLong(), received[i], "Out of order at $i")
    }

    // ── Partitioning ──────────────────────────────────────────────────────────

    @Test
    fun `partitioning - same key always routes to same partition`() {
        val b = testBroker()
        val topic = b.getTopic("events")!!
        assertEquals(topic.partitionFor("BTC-USD"), topic.partitionFor("BTC-USD"))
        assertEquals(topic.partitionFor("ETH-USD"), topic.partitionFor("ETH-USD"))
    }

    @Test
    fun `partitioning - result is within valid range`() {
        val b = testBroker(partitions = 8)
        val topic = b.getTopic("events")!!
        listOf("BTC-USD", "ETH-USD", "EUR-USD", "GBP-USD", "SOL-USD").forEach { key ->
            assertTrue(topic.partitionFor(key) in 0..7)
        }
    }

    // ── Back-pressure ─────────────────────────────────────────────────────────

    @Test
    fun `back-pressure - all events are delivered without dropping`() = runReal(15_000) {
        val capacity = 20
        val total = capacity * 5   // 5× the buffer to force multiple back-pressure cycles
        val b = testBroker(partitions = 1, capacity = capacity)
        val group = b.createConsumerGroup("g1")
        val producer = b.getProducer()
        val consumed = AtomicInteger(0)

        // Slow consumer: introduces artificial latency to force back-pressure
        val consumerJob = launch {
            group.subscribePartition("events", 0) {
                delay(1)  // 1ms per event → producer will outpace consumer and block
                consumed.incrementAndGet()
            }
        }

        repeat(total) { i -> producer.publish("events", "BTC-USD", event("BTC-USD", i.toLong())) }

        while (consumed.get() < total) delay(10)
        consumerJob.cancel()

        // All events must arrive — none dropped due to back-pressure
        assertEquals(total, consumed.get(), "Back-pressure must not drop events")
    }

    // ── Fan-out ───────────────────────────────────────────────────────────────

    @Test
    fun `fan-out - two consumer groups each receive all messages`() = runReal {
        val b = testBroker(partitions = 1)
        val g1 = b.createConsumerGroup("group-1")
        val g2 = b.createConsumerGroup("group-2")
        val producer = b.getProducer()
        val count = 200
        val recv1 = CopyOnWriteArrayList<Long>()
        val recv2 = CopyOnWriteArrayList<Long>()

        val job1 = launch { g1.subscribePartition("events", 0) { recv1.add(it.sequenceId) } }
        val job2 = launch { g2.subscribePartition("events", 0) { recv2.add(it.sequenceId) } }
        delay(50)

        repeat(count) { i -> producer.publish("events", "ETH-USD", event("ETH-USD", i.toLong())) }
        while (recv1.size < count || recv2.size < count) delay(10)
        job1.cancel(); job2.cancel()

        assertEquals(count, recv1.size, "group-1 missing events")
        assertEquals(count, recv2.size, "group-2 missing events")
        assertEquals(recv1.sorted(), recv2.sorted())
    }

    // ── Concurrency ───────────────────────────────────────────────────────────

    @Test
    fun `concurrency - 100 coroutines publishing simultaneously, all consumed`() = runReal(15_000) {
        val b = testBroker(partitions = 8, capacity = 10_000)
        val group = b.createConsumerGroup("g1")
        val producer = b.getProducer()
        val total = 1_000
        val consumed = AtomicInteger(0)

        val consumerJobs = (0..7).map { p ->
            launch { group.subscribePartition("events", p) { consumed.incrementAndGet() } }
        }
        delay(50)

        val publishJobs = (1..100).map { id ->
            launch {
                val sym = "SYM-${id % 10}"
                repeat(10) { i -> producer.publish("events", sym, event(sym, id * 100L + i)) }
            }
        }
        publishJobs.joinAll()
        while (consumed.get() < total) delay(10)
        consumerJobs.forEach { it.cancel() }

        assertEquals(total, consumed.get())
    }

    // ── Metrics ───────────────────────────────────────────────────────────────

    @Test
    fun `metrics - published and consumed counts are accurate`() = runReal {
        val b = testBroker(partitions = 1)
        val group = b.createConsumerGroup("g1")
        val producer = b.getProducer()
        val count = 50
        val consumed = AtomicInteger(0)

        val job = launch { group.subscribePartition("events", 0) { consumed.incrementAndGet() } }
        delay(50)
        repeat(count) { i -> producer.publish("events", "BTC-USD", event("BTC-USD", i.toLong())) }
        while (consumed.get() < count) delay(10)
        job.cancel()

        val m = b.metrics()
        assertEquals(count.toLong(), m.messagesPublished)
        assertEquals(count.toLong(), m.messagesConsumed)
    }

    // ── Offset tracking ───────────────────────────────────────────────────────

    @Test
    fun `offsets - consumer group tracks last sequenceId per partition`() = runReal {
        val b = testBroker(partitions = 1)
        val group = b.createConsumerGroup("g1")
        val producer = b.getProducer()
        val count = 10
        val consumed = AtomicInteger(0)

        val job = launch { group.subscribePartition("events", 0) { consumed.incrementAndGet() } }
        delay(50)
        repeat(count) { i -> producer.publish("events", "BTC-USD", event("BTC-USD", i.toLong())) }
        while (consumed.get() < count) delay(10)
        job.cancel()

        assertEquals(9L, group.getOffset("events", 0))
    }
}
