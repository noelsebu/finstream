package com.tickertape.producer

import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.concurrent.atomic.AtomicInteger

class RetryPolicyTest {

    private val instant = RetryPolicy(maxAttempts = 3, baseDelayMs = 0, maxDelayMs = 0)

    @Test
    fun `returns result immediately on first success`() = runTest {
        val calls = AtomicInteger(0)
        val result = instant.execute("test") {
            calls.incrementAndGet()
            "ok"
        }
        assertEquals("ok", result)
        assertEquals(1, calls.get())
    }

    @Test
    fun `retries and succeeds on Nth attempt`() = runTest {
        val calls = AtomicInteger(0)
        val result = instant.execute("test") {
            if (calls.incrementAndGet() < 3) error("not yet")
            "success"
        }
        assertEquals("success", result)
        assertEquals(3, calls.get())
    }

    @Test
    fun `throws after maxAttempts exhausted`() = runTest {
        val calls = AtomicInteger(0)
        assertThrows<IllegalStateException> {
            instant.execute("test") {
                calls.incrementAndGet()
                error("always fails")
            }
        }
        assertEquals(3, calls.get())
    }
}
