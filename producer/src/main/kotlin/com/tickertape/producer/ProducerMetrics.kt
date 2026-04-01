package com.tickertape.producer

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.LongAdder

class ProducerMetrics {
    private val published = AtomicLong(0)
    private val errors = AtomicLong(0)
    private val latencySum = LongAdder()
    private val latencyCount = LongAdder()
    private val symbols: MutableSet<String> = ConcurrentHashMap.newKeySet()

    fun recordPublish(symbol: String, latencyMs: Long) {
        published.incrementAndGet()
        latencySum.add(latencyMs)
        latencyCount.increment()
        symbols.add(symbol)
    }

    fun recordError() {
        errors.incrementAndGet()
    }

    fun snapshot(): Map<String, Any> = mapOf(
        "eventsPublished" to published.get(),
        "errorCount" to errors.get(),
        "avgPublishLatencyMs" to if (latencyCount.sum() > 0) latencySum.sum() / latencyCount.sum() else 0L,
        "activeSymbols" to symbols.toList().sorted()
    )
}
