package com.tickertape.broker

import java.math.BigDecimal
import java.time.Instant

data class FinancialEvent(
    val eventId: String,
    val symbol: String,
    val price: BigDecimal,
    val volume: BigDecimal?,
    val source: String,
    val timestamp: Instant,
    val sequenceId: Long,
    val eventType: String
)
