package p2pgate.rosen.trace

import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.install
import io.ktor.server.application.pluginOrNull
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.request.receive
import io.ktor.server.response.respond
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import io.ktor.serialization.kotlinx.json.json
import java.security.MessageDigest
import kotlinx.serialization.Serializable
import p2pgate.rosen.offchain.TraceMessage
import p2pgate.rosen.offchain.TraceObservation
import p2pgate.rosen.offchain.TraceRecord

@Serializable
data class TraceMessageResponse(val message: TraceMessage, val observations: List<TraceObservation>)
@Serializable
data class TraceFlowResponse(val traceId: String, val messages: List<TraceMessageResponse>)

fun TraceFlow.toResponse() = TraceFlowResponse(traceId, messages.map { TraceMessageResponse(it.key, it.value) })

fun Application.traceApi(store: TraceStore, bearerToken: String, readToken: String = bearerToken) {
    if (pluginOrNull(ContentNegotiation) == null) install(ContentNegotiation) { json() }
    routing {
        post("/v1/trace") {
            if (!call.traceAuthorized(bearerToken)) {
                call.respond(HttpStatusCode.Unauthorized)
                return@post
            }
            val record = call.receive<TraceRecord>()
            require(record.message.traceId == record.observation.traceId && record.message.messageId == record.observation.messageId)
            store.record(record)
            call.respond(HttpStatusCode.Accepted)
        }
        get("/") { call.respondText(TraceHtml.index(store.traceIds()), ContentType.Text.Html) }
        get("/trace/{id}") {
            val flow = store.load(call.parameters["id"] ?: "")
            if (flow == null) call.respond(HttpStatusCode.NotFound) else call.respondText(TraceHtml.flow(flow), ContentType.Text.Html)
        }
        get("/v1/traces") {
            if (!call.traceAuthorized(readToken)) return@get call.respond(HttpStatusCode.Unauthorized)
            val query = TraceSearchQuery(
                dealId = call.request.queryParameters["dealId"]?.takeIf { it.isNotBlank() },
                deploymentId = call.request.queryParameters["deploymentId"]?.takeIf { it.isNotBlank() },
                traceId = call.request.queryParameters["traceId"]?.takeIf { it.isNotBlank() },
                from = call.request.queryParameters["from"]?.toLongOrNull(),
                to = call.request.queryParameters["to"]?.toLongOrNull(),
                limit = (call.request.queryParameters["limit"]?.toIntOrNull() ?: 50).coerceIn(1, 100),
                cursor = call.request.queryParameters["cursor"]?.toIntOrNull()?.coerceAtLeast(0) ?: 0,
            )
            call.respond(store.search(query))
        }
        get("/v1/traces/{id}") {
            val redacted = call.request.queryParameters["redacted"]?.equals("true", ignoreCase = true) == true
            if (redacted && !call.traceAuthorized(readToken)) return@get call.respond(HttpStatusCode.Unauthorized)
            val flow = store.load(call.parameters["id"] ?: "")
            if (flow == null) call.respond(HttpStatusCode.NotFound) else call.respond((if (redacted) flow.redacted() else flow).toResponse())
        }
        get("/v1/traces/{id}/export") {
            val flow = store.load(call.parameters["id"] ?: "")
            if (flow == null) call.respond(HttpStatusCode.NotFound) else call.respondText(flow.exportJsonl(), ContentType.Application.Json)
        }
    }
}

private fun io.ktor.server.application.ApplicationCall.traceAuthorized(expected: String): Boolean {
    val actual = request.headers["Authorization"]?.encodeToByteArray() ?: return false
    return MessageDigest.isEqual(actual, "Bearer $expected".encodeToByteArray())
}
