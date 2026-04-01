package com.tickertape.producer

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.tickertape.broker.FinancialEvent
import io.ktor.client.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import org.slf4j.LoggerFactory
import java.time.Instant

class FrankfurterClient(private val httpClient: HttpClient) {
    private val logger = LoggerFactory.getLogger(FrankfurterClient::class.java)
    private val mapper = ObjectMapper().registerKotlinModule()

    private val targets = listOf("USD", "GBP", "JPY", "CHF", "CAD")

    suspend fun fetchRates(): List<FinancialEvent> {
        val to = targets.joinToString(",")
        val response: HttpResponse = httpClient.get(
            "https://api.frankfurter.app/latest?from=EUR&to=$to"
        )
        val node = mapper.readTree(response.bodyAsText())
        val rates = node.get("rates") ?: run {
            logger.warn("Frankfurter: no 'rates' field in response")
            return emptyList()
        }
        val now = Instant.now()

        return targets.mapNotNull { currency ->
            val rate = rates.get(currency)?.decimalValue() ?: run {
                logger.warn("Frankfurter: no rate for EUR-{}", currency)
                return@mapNotNull null
            }
            FinancialEvent(
                eventId = "fx-EUR-$currency-${now.toEpochMilli()}",
                symbol = "EUR-$currency",
                price = rate,
                volume = null,
                source = "frankfurter",
                timestamp = now,
                sequenceId = SequenceIdGenerator.next(),
                eventType = "FX_RATE"
            )
        }
    }
}
