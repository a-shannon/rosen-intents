package p2pgate.rosen.monitor

import p2pgate.rosen.offchain.DeploymentManifest
import p2pgate.rosen.offchain.toHex

object MonitorIssueRules {
    data class Settings(
        val minimumCollateral: Long = 1,
        val minimumDealTokens: Long = 2,
        val minimumNanoErg: Long = 2_000_000,
        val poolFormationWarningBlocks: Long = 20,
        val votingWarningBlocks: Long = 10,
        val finalizedDisputeWarningBlocks: Long = 2,
    )

    fun evaluate(
        manifest: DeploymentManifest,
        deals: Collection<MonitoredDeal>,
        disputes: Collection<MonitoredDispute>,
        vaults: Collection<MonitoredVault>,
        pools: Collection<MonitoredPool>,
        events: Collection<MonitorDealEvent>,
        height: Long,
        settings: Settings = Settings(),
    ): List<MonitorIssue> {
        val issues = mutableListOf<MonitorIssue>()
        fun add(rule: String, severity: MonitorIssueSeverity, objectId: String, dealId: String? = null, evidence: String, action: String? = null) {
            issues += MonitorIssue(
                manifest.deploymentId.toHex(), "chain:$rule:$objectId", rule, severity, objectId, dealId,
                firstHeight = height, lastHeight = height, firstObservedAt = 0, lastObservedAt = 0,
                evidence = evidence, recommendedAction = action,
            )
        }
        deals.filter { it.currentBoxId != null }.forEach { deal ->
            val dealDisputes = disputes.filter { it.dealId == deal.dealId && it.currentBoxId != null }
            if (deal.state == MonitorDealState.ACTIVE && height > deal.sourceTimeoutHeight && dealDisputes.none { it.kind == 0 }) {
                add("SOURCE_TIMEOUT_ACTION", MonitorIssueSeverity.WARNING, deal.dealId, deal.dealId,
                    "No confirmed source report at height $height; source timeout was ${deal.sourceTimeoutHeight}", "NO_DEAL_MERGE")
            }
            if (deal.state == MonitorDealState.USER_PAID && deal.serviceDeadline != null && height > deal.serviceDeadline && dealDisputes.none { it.kind == 1 }) {
                add("DESTINATION_TIMEOUT_ACTION", MonitorIssueSeverity.CRITICAL, deal.dealId, deal.dealId,
                    "No confirmed destination settlement at height $height; service deadline was ${deal.serviceDeadline}", "USER_PAYOUT")
            }
        }
        disputes.filter { it.currentBoxId != null }.forEach { dispute ->
            val quorum = dispute.votes.values.groupingBy { it }.eachCount().maxOfOrNull { it.value } ?: 0
            if (dispute.result == 0L && height > dispute.votingDeadline) {
                add("VOTING_ENDED_UNFINALIZED", MonitorIssueSeverity.WARNING, dispute.disputeId, dispute.dealId,
                    "Voting ended at ${dispute.votingDeadline}; result is still pending", "FINALIZE_DISPUTE")
            } else if (dispute.result == 0L && height >= dispute.votingDeadline - settings.votingWarningBlocks && quorum < 5) {
                add("DISPUTE_QUORUM_MISSING", MonitorIssueSeverity.WARNING, dispute.disputeId, dispute.dealId,
                    "Largest vote quorum is $quorum/5 with deadline ${dispute.votingDeadline}", "VOTE")
            }
            if (dispute.result == 0L && dispute.votes.values.distinct().size > 1) {
                add("CONFLICTING_VOTE_DIGESTS", MonitorIssueSeverity.INFO, dispute.disputeId, dispute.dealId,
                    "Operators voted for ${dispute.votes.values.distinct().size} different evidence digests")
            }
            if (dispute.result != 0L && dispute.finalizedHeight != null && height > dispute.finalizedHeight + settings.finalizedDisputeWarningBlocks) {
                val action = when {
                    dispute.kind == 0 && dispute.result == 1L -> "SOURCE_DISPUTE_REPORT"
                    dispute.kind == 0 -> "NO_DEAL_MERGE"
                    dispute.result == 1L -> "SERVICE_MERGE"
                    else -> "USER_PAYOUT"
                }
                add("FINALIZED_DISPUTE_UNCONSUMED", MonitorIssueSeverity.WARNING, dispute.disputeId, dispute.dealId,
                    "Finalized at ${dispute.finalizedHeight} with result ${dispute.result}", action)
            }
        }
        vaults.forEach { vault ->
            val open = deals.count { it.vaultId == vault.vaultId && it.currentBoxId != null }
            if (vault.withdrawalAnnouncedHeight != null && open > 0 && !vault.withdrawn) {
                add("WITHDRAWAL_WITH_OPEN_DEALS", MonitorIssueSeverity.CRITICAL, vault.vaultId, null,
                    "$open deals remain open after withdrawal announcement at ${vault.withdrawalAnnouncedHeight}")
            }
            if (vault.withdrawn && open > 0) {
                add("STRANDED_DEALS_AFTER_WITHDRAWAL", MonitorIssueSeverity.CRITICAL, vault.vaultId, null,
                    "$open deals remain after vault withdrawal at ${vault.withdrawalCompletedHeight}")
            }
            if (!vault.withdrawn && vault.withdrawalAnnouncedHeight != null &&
                height + 1 > vault.withdrawalAnnouncedHeight + manifest.timing.withdrawalCommitGrace
            ) {
                add("WITHDRAWAL_COMMIT_GRACE_CLOSED", MonitorIssueSeverity.WARNING, vault.vaultId, null,
                    "New Commit is no longer valid after announcement at ${vault.withdrawalAnnouncedHeight}")
            }
            if (!vault.withdrawn && vault.collateralAmount.toBigInteger() < settings.minimumCollateral.toBigInteger()) {
                add("LOW_COLLATERAL", MonitorIssueSeverity.WARNING, vault.vaultId, null,
                    "Available collateral is ${vault.collateralAmount}")
            }
            if (!vault.withdrawn && vault.dealTokens < settings.minimumDealTokens) {
                add("LOW_DEAL_TOKENS", MonitorIssueSeverity.WARNING, vault.vaultId, null,
                    "Only ${vault.dealTokens} deal tokens remain")
            }
            if (!vault.withdrawn && vault.nanoErg < settings.minimumNanoErg) {
                add("LOW_VAULT_ERG", MonitorIssueSeverity.WARNING, vault.vaultId, null,
                    "Only ${vault.nanoErg} nanoERG remains")
            }
        }
        pools.forEach { pool ->
            if (!pool.formed && !pool.dissolved && height > pool.creationHeight + settings.poolFormationWarningBlocks) {
                add("POOL_FORMATION_STALLED", MonitorIssueSeverity.WARNING, pool.poolId, null,
                    "Pool has ${pool.formedCount}/8 admitted operators")
            }
            if (pool.formed && pool.permits < 8 && !pool.dissolved) {
                add("POOL_PERMITS_MISSING", MonitorIssueSeverity.CRITICAL, pool.poolId, null,
                    "Formed pool has ${pool.permits}/8 permits")
            }
            if (!pool.dissolved && pool.disputeTokens < 5) {
                add("LOW_DISPUTE_TOKENS", MonitorIssueSeverity.WARNING, pool.poolId, null,
                    "Only ${pool.disputeTokens} dispute tokens remain")
            }
            if (pool.dissolved) {
                val referencing = deals.count { it.currentBoxId != null && (it.sourcePoolId == pool.poolId || it.destinationPoolId == pool.poolId || it.attestationPoolId == pool.poolId) }
                if (referencing > 0) add("DISSOLVED_POOL_WITH_ACTIVE_DEALS", MonitorIssueSeverity.CRITICAL, pool.poolId, null,
                    "$referencing active deals still reference the dissolved pool")
            }
        }
        events.filter { it.type == "UNRECOGNIZED_TRACKED_SPEND" }.forEach { event ->
            issues += MonitorIssue(
                manifest.deploymentId.toHex(), "chain:UNRECOGNIZED_TRACKED_SPEND:${event.eventId}",
                "UNRECOGNIZED_TRACKED_SPEND", MonitorIssueSeverity.CRITICAL, event.objectId, event.dealId,
                firstHeight = event.height, lastHeight = height, firstObservedAt = 0, lastObservedAt = 0,
                evidence = "Tracked protocol input was spent by unrecognized transaction ${event.transactionId} at height ${event.height}",
            )
        }
        return issues.sortedBy { it.key }
    }
}
