package com.tickertape.broker

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

// ── Topic ─────────────────────────────────────────────────────────────────────

class Topic(
    val name: String,
    val partitionCount: Int = 8,
    val capacity: Int = 10_000
) {
    // groupName -> array of per-partition channels
    internal val groupChannels = ConcurrentHashMap<String, Array<Channel<FinancialEvent>>>()

    fun partitionFor(key: String): Int = Math.floorMod(key.hashCode(), partitionCount)

    /** Idempotent — returns existing channels or creates them. */
    internal fun channelsFor(groupName: String): Array<Channel<FinancialEvent>> =
        groupChannels.computeIfAbsent(groupName) {
            Array(partitionCount) { Channel(capacity) }
        }

    fun partitionDepths(): Map<Int, Int> {
        val totals = IntArray(partitionCount)
        groupChannels.values.forEach { channels ->
            channels.forEachIndexed { i, ch -> if (!ch.isEmpty) totals[i]++ }
        }
        return totals.indices.associateWith { totals[it] }
    }
}

// ── Metrics ───────────────────────────────────────────────────────────────────

data class BrokerMetrics(
    val messagesPublished: Long,
    val messagesConsumed: Long,
    val partitionDepths: Map<String, Map<Int, Int>>,
    val consumerGroupOffsets: Map<String, Map<String, Long>>
)

// ── Producer interface ────────────────────────────────────────────────────────

interface BrokerProducer {
    suspend fun publish(topicName: String, key: String, event: FinancialEvent)
    val messagesPublished: Long
}

// ── ConsumerGroup ─────────────────────────────────────────────────────────────

class ConsumerGroup(val name: String, private val broker: Broker) {
    private val offsets = ConcurrentHashMap<String, Long>()
    private val logger = LoggerFactory.getLogger(ConsumerGroup::class.java)
    private val _consumed = AtomicLong(0)
    val messagesConsumed: Long get() = _consumed.get()

    /**
     * Process events on [partitionIndex] of [topicName] sequentially.
     * Run one coroutine per partition to achieve parallel partitions + ordered within each.
     */
    suspend fun subscribePartition(
        topicName: String,
        partitionIndex: Int,
        handler: suspend (FinancialEvent) -> Unit
    ) {
        val topic = broker.getTopic(topicName) ?: error("Topic '$topicName' not found")
        val channel = topic.channelsFor(name)[partitionIndex]   // ensures channel is registered
        for (event in channel) {
            try {
                handler(event)
                _consumed.incrementAndGet()
                offsets["$topicName:$partitionIndex"] = event.sequenceId
            } catch (e: Exception) {
                logger.error("Error in group '{}' p{}: {}", name, partitionIndex, e.message)
            }
        }
    }

    fun getOffset(topicName: String, partitionIndex: Int): Long? = offsets["$topicName:$partitionIndex"]
    fun allOffsets(): Map<String, Long> = offsets.toMap()
}

// ── Broker ────────────────────────────────────────────────────────────────────

class Broker {
    private val topics = ConcurrentHashMap<String, Topic>()
    private val consumerGroups = ConcurrentHashMap<String, ConsumerGroup>()
    private val logger = LoggerFactory.getLogger(Broker::class.java)

    private val _published = AtomicLong(0)
    val messagesPublished: Long get() = _published.get()

    private val _eventFlow = MutableSharedFlow<Pair<String, FinancialEvent>>(extraBufferCapacity = 4096)
    val eventFlow: SharedFlow<Pair<String, FinancialEvent>> = _eventFlow.asSharedFlow()

    fun createTopic(name: String, partitions: Int = 8, capacity: Int = 10_000): Topic {
        val topic = topics.computeIfAbsent(name) {
            logger.info("Creating topic '{}' ({} partitions, cap {})", name, partitions, capacity)
            Topic(name, partitions, capacity)
        }
        // Pre-register channels for any groups already created
        consumerGroups.keys.forEach { groupName -> topic.channelsFor(groupName) }
        return topic
    }

    fun getTopic(name: String): Topic? = topics[name]

    fun getProducer(): BrokerProducer = BrokerProducerImpl(this)

    fun createConsumerGroup(name: String): ConsumerGroup {
        val group = consumerGroups.computeIfAbsent(name) {
            logger.info("Creating consumer group '{}'", name)
            ConsumerGroup(name, this)
        }
        // Pre-register channels on all existing topics so publish never drops
        topics.values.forEach { topic -> topic.channelsFor(name) }
        return group
    }

    fun metrics(): BrokerMetrics = BrokerMetrics(
        messagesPublished = _published.get(),
        messagesConsumed = consumerGroups.values.sumOf { it.messagesConsumed },
        partitionDepths = topics.mapValues { (_, t) -> t.partitionDepths() },
        consumerGroupOffsets = consumerGroups.mapValues { (_, g) -> g.allOffsets() }
    )

    internal suspend fun dispatch(topicName: String, key: String, event: FinancialEvent) {
        val topic = getTopic(topicName) ?: error("Topic '$topicName' not found")
        val partition = topic.partitionFor(key)
        val groupNames = topic.groupChannels.keys.toList()
        if (groupNames.isEmpty()) {
            logger.debug("No consumer groups on '{}', event dropped", topicName)
        } else {
            for (gn in groupNames) {
                topic.channelsFor(gn)[partition].send(event)  // suspends on full → back-pressure
            }
        }
        _published.incrementAndGet()
        _eventFlow.tryEmit(topicName to event)
    }
}

// ── BrokerProducerImpl ────────────────────────────────────────────────────────

internal class BrokerProducerImpl(private val broker: Broker) : BrokerProducer {
    override val messagesPublished: Long get() = broker.messagesPublished
    override suspend fun publish(topicName: String, key: String, event: FinancialEvent) =
        broker.dispatch(topicName, key, event)
}
