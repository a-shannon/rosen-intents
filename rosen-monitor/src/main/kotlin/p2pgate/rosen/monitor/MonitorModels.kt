package p2pgate.rosen.monitor

import kotlinx.serialization.Serializable
import p2pgate.rosen.trace.TraceFlowResponse
import p2pgate.rosen.trace.TraceSummary

@Serializable
enum class MonitorDealState { ACTIVE, USER_PAID, SETTLED, REFUNDED, PAID_OUT }

@Serializable
data class MonitoredDeal(
    val deploymentId: String,
    val dealId: String,
    val vaultId: String,
    val serviceId: String,
    val nonce: Long,
    val sourceChain: Int,
    val sourceAsset: String,
    val sourceAmount: String,
    val destinationChain: Int,
    val destinationAsset: String,
    val minimumReceiveAmount: String,
    val collateralAssetId: String,
    val payoutAmount: String,
    val sourcePoolId: String,
    val destinationPoolId: String,
    val attestationPoolId: String,
    val signedAt: Long,
    val commitHeight: Long,
    val commitTransactionId: String,
    val sourceTimeoutHeight: Long,
    val state: MonitorDealState,
    val currentBoxId: String? = null,
    val serviceDeadline: Long? = null,
    val disputeKinds: Set<Int> = emptySet(),
    val closedHeight: Long? = null,
    val closeTransactionId: String? = null,
    val lastHeight: Long,
)

@Serializable
data class MonitorDealEvent(
    val deploymentId: String,
    val eventId: String,
    val dealId: String? = null,
    val objectId: String,
    val type: String,
    val height: Long,
    val transactionPosition: Int,
    val transactionId: String,
    val details: Map<String, String> = emptyMap(),
)

@Serializable
data class MonitoredDispute(
    val deploymentId: String,
    val disputeId: String,
    val dealId: String,
    val originId: String,
    val kind: Int,
    val openingHeight: Long,
    val votingDeadline: Long,
    val result: Long = 0,
    val paidDigest: String? = null,
    val votes: Map<Int, String> = emptyMap(),
    val currentBoxId: String? = null,
    val finalizedHeight: Long? = null,
    val consumedHeight: Long? = null,
    val lastHeight: Long,
)

@Serializable
data class MonitoredVault(
    val deploymentId: String,
    val vaultId: String,
    val serviceId: String,
    val collateralAssetId: String,
    val collateralAmount: String,
    val dealTokenId: String,
    val dealTokens: Long,
    val nanoErg: Long,
    val nonce: Long,
    val reservedCollateral: String,
    val withdrawalAnnouncedHeight: Long? = null,
    val withdrawalCompletedHeight: Long? = null,
    val openDeals: Int = 0,
    val creationHeight: Long,
    val lastHeight: Long,
    val lastTransactionId: String,
) {
    val withdrawn: Boolean get() = withdrawalCompletedHeight != null
}

@Serializable
data class MonitoredPool(
    val deploymentId: String,
    val poolId: String,
    val formed: Boolean,
    val formedCount: Long,
    val disputeTokens: Long,
    val permits: Int,
    val dissolved: Boolean = false,
    val creationHeight: Long,
    val lastHeight: Long,
    val lastTransactionId: String,
)

@Serializable
enum class MonitorIssueSeverity { INFO, WARNING, CRITICAL }

@Serializable
data class MonitorIssue(
    val deploymentId: String,
    val key: String,
    val rule: String,
    val severity: MonitorIssueSeverity,
    val objectId: String,
    val dealId: String? = null,
    val active: Boolean = true,
    val firstHeight: Long,
    val lastHeight: Long,
    val firstObservedAt: Long,
    val lastObservedAt: Long,
    val evidence: String,
    val recommendedAction: String? = null,
)

@Serializable
data class RuntimeSample(
    val deploymentId: String,
    val source: String,
    val objectId: String,
    val kind: String,
    val observedAt: Long,
    val healthy: Boolean,
    val payload: String,
    val dealId: String? = null,
)

@Serializable
data class CachedTrace(
    val source: String,
    val summary: TraceSummary,
    val flow: TraceFlowResponse,
    val refreshedAt: Long,
)

@Serializable
data class MonitorDealFilter(
    val state: MonitorDealState? = null,
    val serviceId: String? = null,
    val vaultId: String? = null,
    val sourceChain: Int? = null,
    val sourceAsset: String? = null,
    val destinationChain: Int? = null,
    val destinationAsset: String? = null,
    val disputed: Boolean? = null,
    val fromHeight: Long? = null,
    val toHeight: Long? = null,
    val fromSignedAt: Long? = null,
    val toSignedAt: Long? = null,
    val limit: Int = 50,
    val cursor: Int = 0,
)

@Serializable
data class MonitorDealPage(val items: List<MonitoredDeal>, val nextCursor: String? = null)

@Serializable
data class MonitorDealDetails(
    val deal: MonitoredDeal,
    val events: List<MonitorDealEvent>,
    val disputes: List<MonitoredDispute>,
    val issues: List<MonitorIssue>,
    val traces: List<TraceSummary>,
    val runtime: List<RuntimeSample>,
)

@Serializable
data class MonitorReadyResponse(val ready: Boolean, val reasons: List<String>)

@Serializable
data class MonitorOverview(
    val deploymentId: String,
    val chainHeight: Long,
    val nodeHeight: Long,
    val activeDeals: Int,
    val terminalDeals: Int,
    val openDisputes: Int,
    val activeIssues: Int,
    val vaults: Int,
    val pools: Int,
    val runtimeHealthy: Boolean? = null,
)

@Serializable
data class ServiceStats(
    val deploymentId: String,
    val serviceId: String,
    val displayName: String,
    val vaults: Int,
    val activeDeals: Int,
    val settledDeals: Int,
    val refundedDeals: Int,
    val paidOutDeals: Int,
    val collateralAmount: String,
    val reservedCollateral: String,
)

@Serializable
data class AssetStats(
    val deploymentId: String,
    val sourceChain: Int,
    val sourceAsset: String,
    val destinationChain: Int,
    val destinationAsset: String,
    val outcome: String,
    val deals: Int,
    val committedSourceAmount: String,
    val minimumDestinationAmount: String,
    val collateralPayoutAmount: String,
)
