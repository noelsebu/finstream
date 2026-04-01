package com.tickertape.producer

import kotlinx.coroutines.delay
import org.slf4j.LoggerFactory
import kotlin.math.min
import kotlin.random.Random

class RetryPolicy(
    val maxAttempts: Int = 5,
    val baseDelayMs: Long = 1_000,
    val maxDelayMs: Long = 30_000,
    val factor: Double = 2.0
) {
    private val logger = LoggerFactory.getLogger(RetryPolicy::class.java)

    suspend fun <T> execute(name: String, block: suspend () -> T): T {
        repeat(maxAttempts - 1) { attempt ->
            try {
                return block()
            } catch (e: Exception) {
                val delayMs = jitteredDelay(attempt)
                logger.warn(
                    "{} failed (attempt {}/{}), retrying in {}ms: {}",
                    name, attempt + 1, maxAttempts, delayMs, e.message
                )
                delay(delayMs)
            }
        }
        return block() // last attempt — let it throw
    }

    private fun jitteredDelay(attempt: Int): Long {
        val exponential = (baseDelayMs * Math.pow(factor, attempt.toDouble())).toLong()
        val capped = min(exponential, maxDelayMs)
        return (capped * (0.5 + Random.nextDouble() * 0.5)).toLong()
    }
}
