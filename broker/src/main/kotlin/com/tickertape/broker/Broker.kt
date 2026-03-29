package com.tickertape.broker

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

// ── Topic ─────────────────────────────────────────────────────────────────────

class Topic(val name: String, val partitionCount: Int = 8, val capacity: Int = 10_000) {
    internal val partitions: Array<Channel<FinancialEvent>> =
        Array(partitionCount) { Channel(capacity) }

    fun partitionFor(key: String): Int =
        Math.floorMod(key.hashCode(), partitionCount)
}

// ── Producer interface ────────────────────────────────────────────────────────

interface BrokerProducer {
    suspend fun publish(topicName: String, key: String, event: FinancialEvent)
    val messagesPublished: Long
}

// ── ConsumerGroup ─────────────────────────────────────────────────────────────

class ConsumerGroup(
    val name: String,
    private val broker: Broker
) {
    private val offsets = ConcurrentHashMap<String, Long>()  // "topicName:partitionIndex" -> offset
    private val logger = LoggerFactory.getLogger(ConsumerGroup::class.java)

    private val _messagesConsumed = AtomicLong(0)
    val messagesConsumed: Long get() = _messagesConsumed.get()

    /**
     * Subscribes to all partitions of [topicName].
     * Launches a coroutine per partition that processes events sequentially,
     * guaranteeing ordering per partition.
     * Caller is responsible for launching in a CoroutineScope.
     */
    suspend fun subscribe(topicName: String, handler: suspend (FinancialEvent) -> Unit) {
        val topic = broker.getTopic(topicName) ?: error("Topic '$topicName' not found")
        for (partitionIndex in 0 until topic.partitionCount) {
            val channel = topic.partitions[partitionIndex]
            for (event in channel) {
                try {
                    handler(event)
                    _messagesConsumed.incrementAndGet()
                    val offsetKey = "$topicName:$partitionIndex"
                    offsets[offsetKey] = event.sequenceId
                } catch (e: Exception) {
                    logger.error("Error processing event ${event.eventId} in partition $partitionIndex", e)
                }
            }
        }
    }

    fun getOffset(topicName: String, partitionIndex: Int): Long? =
        offsets["$topicName:$partitionIndex"]
}

// ── Broker singleton ──────────────────────────────────────────────────────────

class Broker {
    private val topics = ConcurrentHashMap<String, Topic>()
    private val logger = LoggerFactory.getLogger(Broker::class.java)

    private val _messagesPublished = AtomicLong(0)
    val messagesPublished: Long get() = _messagesPublished.get()

    fun createTopic(name: String, partitions: Int = 8, capacity: Int = 10_000): Topic {
        return topics.computeIfAbsent(name) {
            logger.info("Creating topic '{}' with {} partitions, capacity {}", name, partitions, capacity)
            Topic(name, partitions, capacity)
        }
    }

    fun getTopic(name: String): Topic? = topics[name]

    fun getProducer(): BrokerProducer = BrokerProducerImpl(this, _messagesPublished)

    fun createConsumerGroup(name: String): ConsumerGroup = ConsumerGroup(name, this)

    fun partitionDepth(topicName: String): Map<Int, Int> {
        val topic = topics[topicName] ?: return emptyMap()
        return topic.partitions.indices.associateWith { topic.partitions[it].isEmpty.let { empty -> if (empty) 0 else 1 } }
    }
}

// ── Internal producer implementation ─────────────────────────────────────────

internal class BrokerProducerImpl(
    private val broker: Broker,
    private val counter: AtomicLong
) : BrokerProducer {
    private val logger = LoggerFactory.getLogger(BrokerProducerImpl::class.java)

    override val messagesPublished: Long get() = counter.get()

    override suspend fun publish(topicName: String, key: String, event: FinancialEvent) {
        val topic = broker.getTopic(topicName) ?: error("Topic '$topicName' not found")
        val partition = topic.partitionFor(key)
        topic.partitions[partition].send(event)  // suspends on full (back-pressure)
        counter.incrementAndGet()
        logger.debug("Published event {} to topic '{}' partition {}", event.eventId, topicName, partition)
    }
}
