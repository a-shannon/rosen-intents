package p2pgate.rosen.monitor

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull

object RuntimeIssueRules {
    fun evaluate(samples: Collection<RuntimeSample>, deploymentId: String, height: Long, now: Long, staleAfterMs: Long): List<MonitorIssue> {
        val issues = mutableListOf<MonitorIssue>()
        fun add(sample: RuntimeSample, rule: String, severity: MonitorIssueSeverity, evidence: String, action: String? = null) {
            val key = "runtime:$rule:${sample.source}:${sample.kind}:${sample.objectId}"
            issues += MonitorIssue(
                deploymentId, key, rule, severity, sample.objectId,
                sample.dealId ?: sample.objectId.takeIf { it.length == 64 && sample.kind.contains("deal", ignoreCase = true) },
                firstHeight = height, lastHeight = height, firstObservedAt = now, lastObservedAt = now,
                evidence = evidence.take(400), recommendedAction = action,
            )
        }
        samples.forEach { sample ->
            if (now - sample.observedAt > staleAfterMs) {
                add(sample, "RUNTIME_STALE", MonitorIssueSeverity.WARNING,
                    "Last ${sample.kind} sample from ${sample.source} was at ${sample.observedAt}")
            }
            if (!sample.healthy) {
                val rule = when {
                    sample.kind == "trace-diagnostics" -> "TRACE_FLOW_DIAGNOSTIC"
                    sample.kind == "trace-collection" -> "TRACE_MISSING"
                    else -> "RUNTIME_UNHEALTHY"
                }
                add(sample, rule, if (rule == "TRACE_FLOW_DIAGNOSTIC") MonitorIssueSeverity.INFO else MonitorIssueSeverity.WARNING,
                    "${sample.source} reported ${sample.kind}: ${sample.payload}")
            }
            if (sample.kind == "operator-action" || sample.kind == "service-deal") {
                val payload = runCatching { Json.parseToJsonElement(sample.payload).jsonObject }.getOrNull()
                val pending = payload?.get("pendingActions")?.toString().orEmpty()
                val state = payload?.get("state")?.jsonPrimitive?.content
                val actionState = state ?: Regex("\\\"state\\\":\\\"([A-Z]+)\\\"").find(pending)?.groupValues?.get(1)
                if (actionState in setOf("PREPARED", "SIGNED", "BROADCAST")) {
                    val updatedAt = payload?.get("updatedAt")?.jsonPrimitive?.longOrNull
                    val pendingSince = payload?.get("pendingSince")?.jsonPrimitive?.longOrNull
                    val age = pendingSince?.let { now - it } ?: updatedAt?.let { now - if (it < 10_000_000_000L) it * 1000 else it } ?: 0
                    if (age > staleAfterMs) {
                        add(sample, "ACTION_STUCK", MonitorIssueSeverity.WARNING,
                            "Action remains $actionState; last update is ${updatedAt ?: "unknown"}", "RECONCILE_OUTBOX")
                    }
                }
            }
        }
        return issues.sortedBy { it.key }
    }
}
