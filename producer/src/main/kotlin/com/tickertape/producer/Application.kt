package com.tickertape.producer

import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.tickertape.broker.Broker
import com.tickertape.broker.HttpRelay
import io.ktor.client.*
import io.ktor.client.engine.cio.*
import io.ktor.serialization.jackson.*
import io.ktor.server.application.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.plugins.callloging.*
import io.ktor.server.plugins.contentnegotiation.*
import io.ktor.server.request.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob

fun main() {
    val port = System.getenv("PORT")?.toIntOrNull() ?: 8090
    embeddedServer(Netty, port = port, module = Application::module).start(wait = true)
}

fun Application.module() {
    install(ContentNegotiation) {
        jackson {
            registerModule(JavaTimeModule())
            disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        }
    }
    install(CallLogging)

    val appScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    val broker = Broker()
    broker.createTopic(ProducerService.TOPIC)

    val httpClient = HttpClient(CIO) { expectSuccess = true }

    val producerService = ProducerService(
        producer = broker.getProducer(),
        coinGecko = CoinGeckoClient(httpClient),
        frankfurter = FrankfurterClient(httpClient)
    )

    val relay = HttpRelay(broker)
    val consumerUrl = System.getenv("CONSUMER_URL")
    if (!consumerUrl.isNullOrBlank()) {
        relay.register("$consumerUrl/events", ProducerService.TOPIC)
    }
    relay.start(appScope)
    producerService.start(appScope)

    environment.monitor.subscribe(ApplicationStopped) {
        httpClient.close()
    }

    routing {
        get("/health") {
            call.respond(mapOf("status" to "UP"))
        }
        get("/metrics") {
            call.respond(producerService.metricsSnapshot)
        }
        get("/broker/metrics") {
            call.respond(broker.metrics())
        }
        post("/relay/register") {
            val body = call.receive<Map<String, String>>()
            val url = body["url"] ?: return@post call.respond(mapOf("error" to "missing url"))
            val topic = body["topic"] ?: ProducerService.TOPIC
            relay.register(url, topic)
            call.respond(mapOf("registered" to true, "url" to url, "topic" to topic))
        }
    }
}
