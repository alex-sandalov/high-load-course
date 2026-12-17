package ru.quipy.common.utils

import java.time.Duration
import java.util.ArrayDeque

class SlidingWindowRateLimiter(
    private val rate: Long,
    window: Duration,
) : RateLimiter {
    private val windowNanos = window.toNanos()
    private val timestamps = ArrayDeque<Long>()

    override fun tick(): Boolean = synchronized(timestamps) {
        val now = System.nanoTime()
        while (timestamps.isNotEmpty() && now - timestamps.first >= windowNanos) {
            timestamps.removeFirst()
        }
        if (timestamps.size >= rate) {
            false
        } else {
            timestamps.addLast(now)
            true
        }
    }
}