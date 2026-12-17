package ru.quipy.payments.config

import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import org.springframework.stereotype.Component
import ru.quipy.common.utils.NamedThreadFactory
import java.util.concurrent.Executors

@Component
class PaymentCoroutineScope {
    private val dispatcher = Executors.newFixedThreadPool(64, NamedThreadFactory("payment-executor"))
        .asCoroutineDispatcher()
    val scope = CoroutineScope(dispatcher + SupervisorJob())
    val databaseDispatcher = dispatcher.limitedParallelism(48)

    @PreDestroy
    fun close() {
        scope.cancel()
        dispatcher.close()
    }
}
