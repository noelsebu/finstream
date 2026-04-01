package com.tickertape.producer

import com.tickertape.broker.BrokerProducer
import com.tickertape.broker.FinancialEvent
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory

class ProducerService(
    private val producer: BrokerProducer,
    private val coinGecko: CoinGeckoClient,
    private val frankfurter: FrankfurterClient,
    private val metrics: ProducerMetrics = ProducerMetrics(),
    private val cryptoPollMs: Long = 10_000,   // CoinGecko: ~6 req/min stays well under limits
    private val fxPollMs: Long = 30_000        // Frankfurter: generous; ECB only updates daily
) {
    private val logger = LoggerFactory.getLogger(ProducerService::class.java)
    private val retryPolicy = RetryPolicy()

    val metricsSnapshot: Map<String, Any> get() = metrics.snapshot()

    companion object {
        const val TOPIC = "financial-events"
    }

    fun start(scope: CoroutineScope) {
        scope.launch { pollLoop("CoinGecko", cryptoPollMs) { coinGecko.fetchPrices() } }
        scope.launch { pollLoop("Frankfurter", fxPollMs) { frankfurter.fetchRates() } }
    }

    private suspend fun CoroutineScope.pollLoop(
        name: String,
        intervalMs: Long,
        fetch: suspend () -> List<FinancialEvent>
    ) {
        while (isActive) {
            try {
                val events = retryPolicy.execute(name) { fetch() }
                val t0 = System.currentTimeMillis()
                for (event in events) {
                    producer.publish(TOPIC, event.symbol, event)
                    metrics.recordPublish(event.symbol, System.currentTimeMillis() - t0)
                }
                logger.info("{}: published {} events", name, events.size)
            } catch (e: Exception) {
                metrics.recordError()
                logger.error("{} poll failed after retries: {}", name, e.message)
            }
            delay(intervalMs)
        }
    }
}
