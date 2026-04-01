package com.tickertape.producer

import java.util.concurrent.atomic.AtomicLong

object SequenceIdGenerator {
    private val counter = AtomicLong(0)
    fun next(): Long = counter.incrementAndGet()
}
