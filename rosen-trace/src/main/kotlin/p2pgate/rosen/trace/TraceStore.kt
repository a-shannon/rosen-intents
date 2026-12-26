package p2pgate.rosen.trace

import kotlinx.serialization.Serializable
import p2pgate.rosen.offchain.TraceMessage
import p2pgate.rosen.offchain.TraceObservation
import p2pgate.rosen.offchain.TracePhase
import p2pgate.rosen.offchain.TraceRecord

@Serializable
data class TraceFlow(val traceId: String, val messages: Map<TraceMessage, List<TraceObservation>>)

@Serializable
data class TraceSummary(
    val traceId: String,
    val deploymentId: String,
    val dealId: String? = null,
    val firstSentAt: Long,
    val lastActivityAt: Long,
    val messageCount: Int,
    val observationCount: Int,
    val errorCount: Int,
    val retryCount: Int,
    val complete: Boolean,
)

@Serializable
data class TraceSearchPage(val items: List<TraceSummary>, val nextCursor: String? = null)

data class TraceSearchQuery(
    val dealId: String? = null,
    val deploymentId: String? = null,
    val traceId: String? = null,
    val from: Long? = null,
    val to: Long? = null,
    val limit: Int = 50,
    val cursor: Int = 0,
) {
    init {
        require(limit in 1..100) { "limit must be in 1..100" }
        require(cursor >= 0) { "cursor must be non-negative" }
        require(from == null || to == null || from <= to) { "invalid time range" }
    }
}

interface TraceStore {
    fun record(record: TraceRecord)
    fun load(traceId: String): TraceFlow?
    fun traceIds(): List<String>
    fun search(query: TraceSearchQuery): TraceSearchPage
}

fun TraceFlow.summary(): TraceSummary {
    val observations = messages.values.flatten()
    return TraceSummary(
        traceId = traceId,
        deploymentId = messages.keys.first().deploymentId,
        dealId = messages.keys.firstNotNullOfOrNull { it.dealId },
        firstSentAt = messages.keys.minOf { it.sentAt },
        lastActivityAt = maxOf(messages.keys.maxOf { it.sentAt }, observations.maxOfOrNull { it.recordedAt } ?: Long.MIN_VALUE),
        messageCount = messages.size,
        observationCount = observations.size,
        errorCount = observations.count { it.phase == TracePhase.ERROR },
        retryCount = observations.sumOf { it.retry.coerceAtLeast(0) },
        complete = messages.values.all { flow -> flow.any { it.phase == TracePhase.COMPLETE || it.phase == TracePhase.ERROR } },
    )
}

fun TraceFlow.redacted(): TraceFlow = copy(messages = messages.map { (message, observations) ->
    message.copy(payload = null) to observations.map { it.copy(error = it.error?.let(::redactTraceText)) }
}.toMap())

fun redactTraceText(text: String): String = text
    .replace(Regex("\\b[0-9a-fA-F]{64}\\b"), "<redacted>")
    .replace(Regex("\\b[1-9A-HJ-NP-Za-z0-9_=-]{40,160}\\b"), "<redacted>")
    .take(500)

class InMemoryTraceStore : TraceStore {
    private val messages = mutableMapOf<String, TraceMessage>()
    private val observations = mutableMapOf<String, TraceObservation>()

    @Synchronized
    override fun record(record: TraceRecord) {
        messages[record.message.messageId] = record.message
        observations[record.observation.observationId] = record.observation
    }

    @Synchronized
    override fun load(traceId: String): TraceFlow? {
        if (messages.values.none { it.traceId == traceId }) return null
        val grouped = messages.values.filter { it.traceId == traceId }.associateWith { message ->
            observations.values.filter { it.messageId == message.messageId }.sortedWith(compareBy({ it.recordedAt }, { it.observationId }))
        }
        return TraceFlow(traceId, grouped.toSortedMap(compareBy({ it.sentAt }, { it.messageId })))
    }

    @Synchronized
    override fun traceIds(): List<String> = messages.values.map { it.traceId }.distinct().sorted()

    @Synchronized
    override fun search(query: TraceSearchQuery): TraceSearchPage {
        val matches = traceIds().mapNotNull(::load).filter { flow ->
            flow.messages.keys.any { message ->
                (query.from == null || message.sentAt >= query.from) && (query.to == null || message.sentAt <= query.to)
            }
        }.map { it.summary() }.filter { summary ->
            (query.dealId == null || summary.dealId == query.dealId) &&
                (query.deploymentId == null || summary.deploymentId == query.deploymentId) &&
                (query.traceId == null || summary.traceId == query.traceId)
        }.sortedWith(compareByDescending<TraceSummary> { it.lastActivityAt }.thenBy { it.traceId })
        val items = matches.drop(query.cursor).take(query.limit)
        val next = query.cursor + items.size
        return TraceSearchPage(items, if (next < matches.size) next.toString() else null)
    }
}
