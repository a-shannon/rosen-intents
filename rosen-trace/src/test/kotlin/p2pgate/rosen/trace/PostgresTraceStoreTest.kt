package p2pgate.rosen.trace

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import p2pgate.rosen.offchain.MessageTypes
import p2pgate.rosen.offchain.ProtocolEnvelope
import p2pgate.rosen.offchain.TracePhase
import p2pgate.rosen.offchain.TraceRecord
import p2pgate.rosen.offchain.TraceTransport
import p2pgate.rosen.offchain.traceMessage
import p2pgate.rosen.offchain.traceObservation

class PostgresTraceStoreTest {
    @Test
    fun `deal search and observations survive restart`() {
        val postgres = EmbeddedPostgres.builder().start()
        val jdbc = postgres.getJdbcUrl("postgres", "postgres")
        try {
            val dealId = "04".repeat(32)
            val envelope = ProtocolEnvelope.create("01".repeat(32), "02".repeat(32), "03".repeat(32), MessageTypes.WATCH_REQUEST,
                JsonObject(mapOf("dealId" to JsonPrimitive(dealId))), "user", 100, 1000)
            val message = traceMessage(envelope, "user", "service", TraceTransport.HTTPS, "proofs", null, false)
            PostgresTraceStore(jdbc).use {
                it.record(TraceRecord(message, traceObservation(message, TracePhase.COMPLETE, "service", "completed", 101)))
            }
            PostgresTraceStore(jdbc).use { restored ->
                val page = restored.search(TraceSearchQuery(dealId = dealId, deploymentId = envelope.deploymentId))
                assertEquals(message.traceId, page.items.single().traceId)
                assertEquals(1, page.items.single().observationCount)
                assertEquals(1, restored.load(message.traceId)?.messages?.get(message)?.size)
            }
        } finally {
            postgres.close()
        }
    }
}
