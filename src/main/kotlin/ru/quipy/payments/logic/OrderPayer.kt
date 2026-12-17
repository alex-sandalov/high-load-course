package ru.quipy.payments.logic

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.springframework.stereotype.Service
import ru.quipy.payments.config.PaymentCoroutineScope
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    private val paymentCoroutines: PaymentCoroutineScope,
) {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    private val payments = Channel<PaymentRequest>(2200)

    @PostConstruct
    fun start() {
        repeat(64) {
            paymentCoroutines.scope.launch {
                for (request in payments) {
                    try {
                        withContext(paymentCoroutines.databaseDispatcher) {
                            paymentESService.create {
                                it.create(request.paymentId, request.orderId, request.amount)
                            }
                        }
                        logger.trace("Payment ${request.paymentId} for order ${request.orderId} created.")
                        paymentService.submitPaymentRequest(request.paymentId, request.amount, request.createdAt, request.deadline)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        logger.error("Failed to submit payment ${request.paymentId} for order ${request.orderId}", e)
                    }
                }
            }
        }
    }

    suspend fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        payments.send(PaymentRequest(orderId, amount, paymentId, createdAt, deadline))
        return createdAt
    }

    @PreDestroy
    fun close() {
        payments.close()
    }

    private data class PaymentRequest(
        val orderId: UUID,
        val amount: Int,
        val paymentId: UUID,
        val createdAt: Long,
        val deadline: Long,
    )
}
