package com.tickertape.producer

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.tickertape.broker.FinancialEvent
import io.ktor.client.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import org.slf4j.LoggerFactory
import java.time.Instant

class CoinGeckoClient(private val httpClient: HttpClient) {
    private val logger = LoggerFactory.getLogger(CoinGeckoClient::class.java)
    private val mapper = ObjectMapper().registerKotlinModule()

    private val coins = listOf("bitcoin", "ethereum", "solana", "ripple", "cardano")
    private val symbolMap = mapOf(
        "bitcoin" to "BTC-USD",
        "ethereum" to "ETH-USD",
        "solana" to "SOL-USD",
        "ripple" to "XRP-USD",
        "cardano" to "ADA-USD"
    )

    suspend fun fetchPrices(): List<FinancialEvent> {
        val ids = coins.joinToString(",")
        val response: HttpResponse = httpClient.get(
            "https://api.coingecko.com/api/v3/simple/price?ids=$ids&vs_currencies=usd&include_24hr_vol=true"
        )
        val node: JsonNode = mapper.readTree(response.bodyAsText())
        val now = Instant.now()

        return coins.mapNotNull { coin ->
            val coinNode = node.get(coin) ?: run {
                logger.warn("CoinGecko: no data for {}", coin)
                return@mapNotNull null
            }
            val price = coinNode.get("usd")?.decimalValue() ?: return@mapNotNull null
            val volume = coinNode.get("usd_24h_vol")?.decimalValue()
            val symbol = symbolMap[coin] ?: return@mapNotNull null

            FinancialEvent(
                eventId = "cg-$coin-${now.toEpochMilli()}",
                symbol = symbol,
                price = price,
                volume = volume,
                source = "coingecko",
                timestamp = now,
                sequenceId = SequenceIdGenerator.next(),
                eventType = "CRYPTO_PRICE"
            )
        }
    }
}
