package com.tickertape.dashboard

import io.ktor.client.request.*
import io.ktor.http.*
import io.ktor.server.testing.*
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.math.BigDecimal

class DashboardTest {

    @Test
    fun `health endpoint returns UP`() = testApplication {
        application { module() }
        val response = client.get("/health")
        assertEquals(HttpStatusCode.OK, response.status)
    }

    @Test
    fun `root serves index page`() = testApplication {
        application { module() }
        val response = client.get("/")
        assertEquals(HttpStatusCode.OK, response.status)
    }

    @Test
    fun `fragments-metrics returns 200 with empty state`() = testApplication {
        application { module() }
        val response = client.get("/fragments/metrics")
        assertEquals(HttpStatusCode.OK, response.status)
    }

    @Test
    fun `fragments-prices returns 200 with empty state`() = testApplication {
        application { module() }
        val response = client.get("/fragments/prices")
        assertEquals(HttpStatusCode.OK, response.status)
    }

    @Test
    fun `fragments-anomalies returns 200 with empty state`() = testApplication {
        application { module() }
        val response = client.get("/fragments/anomalies")
        assertEquals(HttpStatusCode.OK, response.status)
    }

    @Test
    fun `DashboardState priceRows reflects updated prices`() {
        DashboardState.prices["BTC-USD"] = BigDecimal("65000.00")
        DashboardState.prices["ETH-USD"] = BigDecimal("3200.00")

        val rows = DashboardState.priceRows()
        assertEquals(2, rows.size)
        assertTrue(rows.any { it.symbol == "BTC-USD" && it.lastPrice == "65000.00" })
        assertTrue(rows.any { it.symbol == "ETH-USD" && it.lastPrice == "3200.00" })

        // cleanup
        DashboardState.prices.remove("BTC-USD")
        DashboardState.prices.remove("ETH-USD")
    }

    @Test
    fun `DashboardState metricsView returns dashes when no data`() {
        val metrics = DashboardState.metricsView()
        assertEquals("—", metrics.latencyP50)
        assertEquals("—", metrics.latencyP99)
    }
}
