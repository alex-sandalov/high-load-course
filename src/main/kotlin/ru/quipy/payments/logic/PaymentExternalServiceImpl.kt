package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit
import kotlin.math.min


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val requestTimeout: Duration,
    meterRegistry: MeterRegistry,
    private val client: HttpClient,
    private val scope: CoroutineScope,
    private val databaseDispatcher: CoroutineDispatcher,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val rateLimiter = SlidingWindowRateLimiter(rateLimitPerSec.toLong(), Duration.ofMillis(1_020))
    private val ongoingWindow = Semaphore(parallelRequests)
    private val attempts = meterRegistry.counter("payment.attempts", "service", serviceName, "account", accountName)
    private val responseErrors = meterRegistry.counter("payment.response.errors", "service", serviceName, "account", accountName)
    private val retries = meterRegistry.counter("payment.retries", "service", serviceName, "account", accountName)
    private val timeoutRetries = meterRegistry.counter("payment.timeout.retries", "service", serviceName, "account", accountName)
    private val timeouts = meterRegistry.counter("payment.timeouts", "service", serviceName, "account", accountName)
    private val requestDuration = Timer.builder("payment.request.duration")
        .tags("service", serviceName, "account", accountName)
        .publishPercentiles(0.5, 0.85, 0.95, 0.99)
        .register(meterRegistry)

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        scope.launch {
            pay(paymentId, amount, paymentStartedAt, deadline)
        }
    }

    private suspend fun pay(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val reserve = min(requestAverageProcessingTime.toMillis(), requestTimeout.toMillis())
        var sent = false
        var retryAfterTimeout = false
        repeat(3) { attemptNumber ->
            if (now() + reserve > deadline) {
                if (!sent) close(paymentId, paymentStartedAt, false, "deadline exceeded before submit")
                return
            }
            val transactionId = UUID.randomUUID()
            ongoingWindow.acquire()
            try {
                val submittedAt = now()
                withContext(databaseDispatcher) {
                    paymentESService.update(paymentId) {
                        it.logSubmission(true, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
                    }
                }
                sent = true
                val attempt = post(transactionId, paymentId, amount, deadline, attemptNumber > 0, retryAfterTimeout)
                retryAfterTimeout = attempt.timedOut
                withContext(databaseDispatcher) {
                    paymentESService.update(paymentId) {
                        it.logProcessing(attempt.ok, now(), transactionId, attempt.reason)
                    }
                }
                if (attempt.ok || !attempt.retry) return
                if (attempt.wait > 0) {
                    if (now() + attempt.wait + reserve > deadline) return
                    delay(attempt.wait)
                }
            } finally {
                ongoingWindow.release()
            }
        }
    }

    private suspend fun post(transactionId: UUID, paymentId: UUID, amount: Int, deadline: Long, retry: Boolean, retryAfterTimeout: Boolean): Attempt {
        while (!rateLimiter.tick()) {
            val pause = min(20L, deadline - now())
            if (pause <= 0) return Attempt(false, true, "rate limit left no time before deadline", 0)
            delay(pause)
        }
        val remaining = Duration.ofMillis(min(requestTimeout.toMillis(), deadline - now()).coerceAtLeast(1))
        val processingTimeout = Duration.ofMillis((remaining.toMillis() - 100).coerceAtLeast(1))
        val request = HttpRequest.newBuilder().run {
            uri(URI("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$processingTimeout"))
            timeout(remaining)
            POST(HttpRequest.BodyPublishers.noBody())
        }.build()
        attempts.increment()
        if (retry) retries.increment()
        if (retryAfterTimeout) timeoutRetries.increment()
        val started = System.nanoTime()
        return try {
            client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).await().let { response ->
                val code = response.statusCode()
                val retryAfter = response.headers().firstValue("Retry-After").orElse(null)?.toLongOrNull()?.times(1_000)
                when {
                    code == 429 -> Attempt(false, true, "429 Too Many Requests", retryAfter ?: 1_000)
                    code in setOf(400, 401, 403, 404, 405) -> Attempt(false, false, "HTTP $code", 0)
                    code == 408 || code >= 500 -> Attempt(false, true, "HTTP $code", retryAfter ?: 200)
                    else -> readBody(response, transactionId, paymentId)
                }.also { if (code !in 200..299 || !it.ok) responseErrors.increment() }
            }
        } catch (e: IOException) {
            val timedOut = e is HttpTimeoutException
            if (timedOut) timeouts.increment()
            if (!timedOut) logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)
            Attempt(false, true, if (timedOut) "Request timeout." else e.message, if (timedOut) 0 else 200, timedOut)
        } finally {
            requestDuration.record(System.nanoTime() - started, TimeUnit.NANOSECONDS)
        }
    }

    private fun readBody(response: HttpResponse<String>, transactionId: UUID, paymentId: UUID): Attempt {
        val raw = response.body()
        val body = try {
            mapper.readValue(raw, ExternalSysResponse::class.java)
        } catch (e: Exception) {
            logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.statusCode()}, reason: $raw")
            return Attempt(false, response.statusCode() >= 500, e.message, 200)
        }
        logger.debug("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")
        return if (body.result) Attempt(true, false, body.message, 0) else Attempt(false, true, body.message, 0)
    }

    private suspend fun close(paymentId: UUID, paymentStartedAt: Long, submitted: Boolean, reason: String) = withContext(databaseDispatcher) {
        val transactionId = UUID.randomUUID()
        val at = now()
        paymentESService.update(paymentId) {
            it.logSubmission(submitted, transactionId, at, Duration.ofMillis(at - paymentStartedAt))
        }
        paymentESService.update(paymentId) {
            it.logProcessing(false, now(), transactionId, reason)
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()

private data class Attempt(val ok: Boolean, val retry: Boolean, val reason: String?, val wait: Long, val timedOut: Boolean = false)
