package com.tickertape.producer

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class SequenceIdGeneratorTest {

    @Test
    fun `ids are monotonically increasing`() {
        val a = SequenceIdGenerator.next()
        val b = SequenceIdGenerator.next()
        val c = SequenceIdGenerator.next()
        assertTrue(a < b && b < c, "IDs must be strictly increasing")
    }

    @Test
    fun `ids are unique under concurrent access`() {
        val ids = ConcurrentLinkedQueue<Long>()
        val pool = Executors.newFixedThreadPool(8)
        repeat(1000) {
            pool.submit { ids.add(SequenceIdGenerator.next()) }
        }
        pool.shutdown()
        pool.awaitTermination(5, TimeUnit.SECONDS)

        assertEquals(1000, ids.toSet().size, "All 1000 concurrent IDs must be unique")
    }
}
