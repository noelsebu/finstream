package com.tickertape.producer

import io.ktor.server.application.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.plugins.callloging.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import io.ktor.server.plugins.contentnegotiation.*
import io.ktor.serialization.jackson.*
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule

fun main() {
    embeddedServer(Netty, port = 8080, module = Application::module).start(wait = true)
}

fun Application.module() {
    install(ContentNegotiation) {
        jackson {
            registerModule(JavaTimeModule())
            disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        }
    }
    install(CallLogging)

    routing {
        get("/health") {
            call.respond(mapOf("status" to "UP"))
        }
        get("/metrics") {
            call.respond(mapOf(
                "eventsPublished" to 0,
                "errorCount" to 0,
                "avgPublishLatencyMs" to 0,
                "activeSymbols" to emptyList<String>()
            ))
        }
    }
}
