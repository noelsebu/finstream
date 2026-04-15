package com.tickertape.dashboard

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.ktor.client.*
import io.ktor.client.engine.cio.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.serialization.jackson.*
import io.ktor.server.application.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.plugins.callloging.*
import io.ktor.server.plugins.contentnegotiation.*
import io.ktor.server.http.content.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import io.ktor.server.thymeleaf.*
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import org.thymeleaf.templateresolver.ClassLoaderTemplateResolver
import java.math.BigDecimal
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.LongAdder

// ── Config ────────────────────────────────────────────────────────────────────

val producerUrl: String = System.getenv("PRODUCER_URL") ?: "http://localhost:8080"
val consumerUrl: String = System.getenv("CONSUMER_URL") ?: "http://localhost:8081"

// ── View models ───────────────────────────────────────────────────────────────

data class PriceRow(
    val symbol: String,
    val lastPrice: String,
    val avg10s: String,
    val avg30s: String,
    val avg60s: String,
    val velocity: String
)

data class MetricsView(
    val eventsPerSec: String,
    val latencyP50: String,
    val latencyP99: String,
    val consumerLag: String
)

data class AnomalyRow(
    val timestamp: String,
    val symbol: String,
    val expectedRange: String,
    val actualPrice: String,
    val severity: String
)

// ── In-memory state ───────────────────────────────────────────────────────────

object DashboardState {
    val prices      = ConcurrentHashMap<String, BigDecimal>()
    val avgs        = ConcurrentHashMap<String, ConcurrentHashMap<String, Double>>()
    val velocities  = ConcurrentHashMap<String, Double>()
    val recentAnomalies = CopyOnWriteArrayList<AnomalyRow>()

    private val totalEvents    = LongAdder()
    private val consumerEvents = AtomicLong(0)
    private val startMs        = AtomicLong(System.currentTimeMillis())
    private val latencySamples = CopyOnWriteArrayList<Long>()

    fun setTotalPublished(n: Long) {
        totalEvents.reset()
        totalEvents.add(n)
    }

    fun setConsumerProcessed(n: Long) { consumerEvents.set(n) }

    fun recordLatency(ms: Long) {
        latencySamples.add(ms)
        if (latencySamples.size > 300) latencySamples.removeAt(0)
    }

    fun priceRows(): List<PriceRow> = prices.keys.sorted().map { sym ->
        val symAvgs = avgs[sym] ?: ConcurrentHashMap()
        PriceRow(
            symbol   = sym,
            lastPrice = prices[sym]?.toPlainString() ?: "—",
            avg10s   = symAvgs["10s"]?.let { "%.4f".format(it) } ?: "—",
            avg30s   = symAvgs["30s"]?.let { "%.4f".format(it) } ?: "—",
            avg60s   = symAvgs["60s"]?.let { "%.4f".format(it) } ?: "—",
            velocity = velocities[sym]?.let { "%+.4f".format(it) } ?: "—"
        )
    }

    fun metricsView(): MetricsView {
        val sorted = latencySamples.sorted()
        val p50 = if (sorted.isEmpty()) "—" else "${sorted[sorted.size / 2]} ms"
        val p99 = if (sorted.isEmpty()) "—" else "${sorted[(sorted.size * 0.99).toInt().coerceAtMost(sorted.size - 1)]} ms"
        val elapsedSec = ((System.currentTimeMillis() - startMs.get()) / 1000.0).coerceAtLeast(1.0)
        val eps = "%.1f".format(totalEvents.sum() / elapsedSec)
        val lag = (totalEvents.sum() - consumerEvents.get()).coerceAtLeast(0)
        val lagStr = if (totalEvents.sum() == 0L) "—" else "$lag"
        return MetricsView(eventsPerSec = eps, latencyP50 = p50, latencyP99 = p99, consumerLag = lagStr)
    }
}

// ── Polling ───────────────────────────────────────────────────────────────────

private val logger = LoggerFactory.getLogger("DashboardPoller")
private val mapper = ObjectMapper()
    .registerKotlinModule()
    .registerModule(JavaTimeModule())
    .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
    .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)

fun startPolling(scope: CoroutineScope, httpClient: HttpClient) {
    scope.launch(Dispatchers.IO) {
        while (isActive) {
            runCatching {
                val body = httpClient.get("$producerUrl/metrics").bodyAsText()
                val node = mapper.readTree(body)
                val published = node["eventsPublished"]?.longValue() ?: 0L
                DashboardState.setTotalPublished(published)
            }.onFailure { logger.debug("producer metrics poll failed: {}", it.message) }
            delay(3_000)
        }
    }

    scope.launch(Dispatchers.IO) {
        while (isActive) {
            runCatching {
                val body = httpClient.get("$consumerUrl/aggregations").bodyAsText()
                val node = mapper.readTree(body)
                node.fields().forEach { (sym, aggList) ->
                    val symMap = DashboardState.avgs.getOrPut(sym) { ConcurrentHashMap() }
                    aggList.forEach { agg ->
                        val window = agg["window"]?.textValue() ?: return@forEach
                        symMap[window] = agg["avgPrice"]?.doubleValue() ?: return@forEach
                        if (window == "10s") {
                            DashboardState.velocities[sym] = agg["velocity"]?.doubleValue() ?: 0.0
                            agg["maxPrice"]?.doubleValue()?.let {
                                DashboardState.prices[sym] = BigDecimal(it.toString())
                            }
                        }
                    }
                }
            }.onFailure { logger.debug("consumer aggregations poll failed: {}", it.message) }
            delay(5_000)
        }
    }

    scope.launch(Dispatchers.IO) {
        while (isActive) {
            runCatching {
                val body = httpClient.get("$consumerUrl/stats").bodyAsText()
                val node = mapper.readTree(body)
                val processed = node["eventsProcessed"]?.longValue() ?: 0L
                val latencyMs = node["avgProcessLatencyMs"]?.longValue() ?: 0L
                DashboardState.setConsumerProcessed(processed)
                if (latencyMs > 0) DashboardState.recordLatency(latencyMs)
            }.onFailure { logger.debug("consumer stats poll failed: {}", it.message) }
            delay(3_000)
        }
    }

    scope.launch(Dispatchers.IO) {
        while (isActive) {
            runCatching {
                val body = httpClient.get("$consumerUrl/anomalies").bodyAsText()
                val rows = mapper.readTree(body).mapNotNull { a ->
                    val sym     = a["symbol"]?.textValue()      ?: return@mapNotNull null
                    val low     = a["expectedLow"]?.doubleValue()  ?: return@mapNotNull null
                    val high    = a["expectedHigh"]?.doubleValue() ?: return@mapNotNull null
                    val actual  = a["actualPrice"]?.doubleValue()  ?: return@mapNotNull null
                    val sev     = a["severity"]?.textValue()    ?: "UNKNOWN"
                    val ts      = a["detectedAt"]?.textValue()  ?: Instant.now().toString()
                    AnomalyRow(
                        timestamp     = ts.take(19).replace("T", " "),
                        symbol        = sym,
                        expectedRange = "%.2f – %.2f".format(low, high),
                        actualPrice   = "%.4f".format(actual),
                        severity      = sev
                    )
                }
                DashboardState.recentAnomalies.clear()
                DashboardState.recentAnomalies.addAll(rows.takeLast(20))
            }.onFailure { logger.debug("consumer anomalies poll failed: {}", it.message) }
            delay(5_000)
        }
    }
}

// ── Entry point ───────────────────────────────────────────────────────────────

fun main() {
    embeddedServer(Netty, port = 8082, module = Application::module).start(wait = true)
}

fun Application.module() {
    install(ContentNegotiation) {
        jackson {
            registerModule(JavaTimeModule())
            disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        }
    }
    install(CallLogging)
    install(Thymeleaf) {
        setTemplateResolver(ClassLoaderTemplateResolver().apply {
            prefix = "templates/"
            suffix = ".html"
            characterEncoding = "utf-8"
        })
    }

    val appScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    val httpClient = HttpClient(CIO) { expectSuccess = false }

    startPolling(appScope, httpClient)
    environment.monitor.subscribe(ApplicationStopped) { httpClient.close() }

    routing {
        staticResources("/static", "static")
        get("/") {
            call.respond(ThymeleafContent("index", emptyMap()))
        }
        get("/health") {
            call.respond(mapOf("status" to "UP"))
        }

        // HTMX fragment endpoints — polled every 2-5s by the page
        get("/fragments/metrics") {
            call.respond(ThymeleafContent("fragments/metrics",
                mapOf("metrics" to DashboardState.metricsView())))
        }
        get("/fragments/prices") {
            call.respond(ThymeleafContent("fragments/prices",
                mapOf("prices" to DashboardState.priceRows())))
        }
        get("/fragments/anomalies") {
            call.respond(ThymeleafContent("fragments/anomalies",
                mapOf("anomalies" to DashboardState.recentAnomalies.toList())))
        }

        // SSE proxy — byte-streams consumer's /events/stream to browser
        get("/events/stream") {
            call.response.headers.append("Cache-Control", "no-cache")
            call.response.headers.append("Connection", "keep-alive")
            call.respondOutputStream(io.ktor.http.ContentType.Text.EventStream) {
                runCatching {
                    val upstream = httpClient.get("$consumerUrl/events/stream")
                    val channel = upstream.bodyAsChannel()
                    val buf = java.nio.ByteBuffer.allocate(4096)
                    while (!channel.isClosedForRead) {
                        buf.clear()
                        val n = channel.readAvailable(buf)
                        if (n > 0) { write(buf.array(), 0, n); flush() }
                    }
                }.onFailure { logger.debug("SSE proxy closed: {}", it.message) }
            }
        }
    }
}
