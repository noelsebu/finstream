package com.tickertape.broker

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.filter
import org.slf4j.LoggerFactory
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong

/**
 * HttpRelay watches the broker's eventFlow and forwards batches of events
 * to registered consumer URLs via HTTP POST.
 *
 * Registered consumers call:  POST /relay/register  { "url": "http://consumer:8081/events", "topic": "financial-events" }
 * The relay then batches and POSTs events to that URL as JSON arrays.
 */
class HttpRelay(
    private val broker: Broker,
    private val batchSize: Int = 50,
    private val flushIntervalMs: Long = 200
) {
    data class ConsumerRegistration(val url: String, val topic: String)

    private val registrations = CopyOnWriteArrayList<ConsumerRegistration>()
    private val logger = LoggerFactory.getLogger(HttpRelay::class.java)
    private val mapper: ObjectMapper = ObjectMapper()
        .registerKotlinModule()
        .registerModule(JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)

    private val httpClient: HttpClient = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(5))
        .build()

    private val _forwardedCount = AtomicLong(0)
    val forwardedCount: Long get() = _forwardedCount.get()

    fun register(url: String, topic: String) {
        registrations.add(ConsumerRegistration(url, topic))
        logger.info("Registered HTTP consumer: {} for topic '{}'", url, topic)
    }

    fun start(scope: CoroutineScope) {
        // Buffer per (url, topic) and flush periodically
        val buffers = mutableMapOf<ConsumerRegistration, MutableList<FinancialEvent>>()

        scope.launch {
            broker.eventFlow
                .catch { e -> logger.error("eventFlow error", e) }
                .collect { (topicName, event) ->
                    for (reg in registrations) {
                        if (reg.topic == topicName) {
                            buffers.getOrPut(reg) { mutableListOf() }.add(event)
                            if ((buffers[reg]?.size ?: 0) >= batchSize) {
                                flush(reg, buffers)
                            }
                        }
                    }
                }
        }

        // Periodic flush for under-full batches
        scope.launch {
            while (isActive) {
                delay(flushIntervalMs)
                for (reg in registrations) {
                    if ((buffers[reg]?.size ?: 0) > 0) {
                        flush(reg, buffers)
                    }
                }
            }
        }
    }

    private fun flush(reg: ConsumerRegistration, buffers: MutableMap<ConsumerRegistration, MutableList<FinancialEvent>>) {
        val batch = buffers.remove(reg) ?: return
        if (batch.isEmpty()) return
        try {
            val body = mapper.writeValueAsString(batch)
            val request = HttpRequest.newBuilder()
                .uri(URI.create(reg.url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .timeout(Duration.ofSeconds(5))
                .build()
            val response = httpClient.send(request, HttpResponse.BodyHandlers.ofString())
            if (response.statusCode() in 200..299) {
                _forwardedCount.addAndGet(batch.size.toLong())
            } else {
                logger.warn("HTTP relay to {} returned {}", reg.url, response.statusCode())
            }
        } catch (e: Exception) {
            logger.error("HTTP relay flush to {} failed: {}", reg.url, e.message)
        }
    }
}
