package com.tickertape.producer

import com.tickertape.broker.Broker
import com.tickertape.broker.FinancialEvent
import io.mockk.coEvery
import io.mockk.mockk
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.time.Instant

@OptIn(ExperimentalCoroutinesApi::class)
class ProducerServiceTest {

    private fun makeEvent(symbol: String, type: String) = FinancialEvent(
        eventId = "test-$symbol",
        symbol = symbol,
        price = BigDecimal("100.00"),
        volume = null,
        source = "test",
        timestamp = Instant.now(),
        sequenceId = SequenceIdGenerator.next(),
        eventType = type
    )

    @Test
    fun `publishes crypto and fx events to broker`() = runTest {
        val broker = Broker()
        broker.createTopic(ProducerService.TOPIC)

        val coinGecko = mockk<CoinGeckoClient>()
        val frankfurter = mockk<FrankfurterClient>()

        coEvery { coinGecko.fetchPrices() } returns listOf(
            makeEvent("BTC-USD", "CRYPTO_PRICE"),
            makeEvent("ETH-USD", "CRYPTO_PRICE")
        )
        coEvery { frankfurter.fetchRates() } returns listOf(
            makeEvent("EUR-USD", "FX_RATE")
        )

        val service = ProducerService(
            producer = broker.getProducer(),
            coinGecko = coinGecko,
            frankfurter = frankfurter,
            cryptoPollMs = 5_000,
            fxPollMs = 5_000
        )

        // backgroundScope: long-running loops don't need to complete for runTest to pass
        service.start(backgroundScope)
        advanceTimeBy(1)

        val snapshot = service.metricsSnapshot
        val published = snapshot["eventsPublished"] as Long
        assertTrue(published >= 3, "Expected at least 3 events published, got $published")

        @Suppress("UNCHECKED_CAST")
        val symbols = snapshot["activeSymbols"] as List<String>
        assertTrue("BTC-USD" in symbols)
        assertTrue("ETH-USD" in symbols)
        assertTrue("EUR-USD" in symbols)
    }

    @Test
    fun `records errors when fetch fails`() = runTest {
        val broker = Broker()
        broker.createTopic(ProducerService.TOPIC)

        val coinGecko = mockk<CoinGeckoClient>()
        val frankfurter = mockk<FrankfurterClient>()

        coEvery { coinGecko.fetchPrices() } throws RuntimeException("network error")
        coEvery { frankfurter.fetchRates() } throws RuntimeException("network error")

        val service = ProducerService(
            producer = broker.getProducer(),
            coinGecko = coinGecko,
            frankfurter = frankfurter,
            cryptoPollMs = 5_000,
            fxPollMs = 5_000
        )

        service.start(backgroundScope)
        // Advance past the retry delays (maxAttempts=5, maxDelayMs=30s → up to ~60s total)
        advanceTimeBy(120_000)

        val snapshot = service.metricsSnapshot
        val errors = snapshot["errorCount"] as Long
        assertTrue(errors >= 2, "Expected at least 2 errors recorded, got $errors")
        assertEquals(0L, snapshot["eventsPublished"] as Long)
    }
}
