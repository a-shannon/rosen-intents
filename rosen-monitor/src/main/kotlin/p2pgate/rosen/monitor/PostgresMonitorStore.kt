package p2pgate.rosen.monitor

import java.sql.DriverManager
import java.sql.ResultSet
import java.util.Properties
import kotlinx.serialization.json.Json
import p2pgate.rosen.offchain.ChainBlock
import p2pgate.rosen.offchain.ChainTransaction
import p2pgate.rosen.offchain.DeploymentManifest
import p2pgate.rosen.offchain.RosenIndexerSnapshot
import p2pgate.rosen.offchain.RosenStateCodec

class PostgresMonitorStore(
    jdbcUrl: String,
    properties: Properties = Properties(),
    override val manifest: DeploymentManifest,
    private val startHeight: Int,
    override val issueSettings: MonitorIssueRules.Settings = MonitorIssueRules.Settings(),
) : MonitorStore {
    private val connection = DriverManager.getConnection(jdbcUrl, properties).apply { autoCommit = false }
    private val json = Json
    private var projection: MonitorProjection? = null

    init {
        transaction {
            connection.createStatement().use { statement ->
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_chain_cursor(deployment_id TEXT PRIMARY KEY,height INTEGER NOT NULL,header_id TEXT,node_height BIGINT NOT NULL DEFAULT -1,reorg_count BIGINT NOT NULL DEFAULT 0)")
                statement.executeUpdate("ALTER TABLE monitor_chain_cursor ADD COLUMN IF NOT EXISTS reorg_count BIGINT NOT NULL DEFAULT 0")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_chain_blocks(deployment_id TEXT NOT NULL,height INTEGER NOT NULL,block_id TEXT NOT NULL,PRIMARY KEY(deployment_id,height))")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_chain_transactions(deployment_id TEXT NOT NULL,height INTEGER NOT NULL,position INTEGER NOT NULL,tx_id TEXT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(deployment_id,height,position),UNIQUE(deployment_id,tx_id))")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_snapshots(deployment_id TEXT NOT NULL,height INTEGER NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(deployment_id,height))")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_deals(deployment_id TEXT NOT NULL,deal_id TEXT NOT NULL,state TEXT NOT NULL,vault_id TEXT NOT NULL,service_id TEXT NOT NULL,source_chain INTEGER NOT NULL,source_asset TEXT NOT NULL,destination_chain INTEGER NOT NULL,destination_asset TEXT NOT NULL,commit_height BIGINT NOT NULL,disputed BOOLEAN NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(deployment_id,deal_id))")
                statement.executeUpdate("CREATE INDEX IF NOT EXISTS monitor_deal_filter ON monitor_deals(deployment_id,state,service_id,source_chain,source_asset,destination_chain,destination_asset,commit_height)")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_events(deployment_id TEXT NOT NULL,event_id TEXT NOT NULL,deal_id TEXT,object_id TEXT NOT NULL,type TEXT NOT NULL,height BIGINT NOT NULL,position INTEGER NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(deployment_id,event_id))")
                statement.executeUpdate("CREATE INDEX IF NOT EXISTS monitor_event_deal ON monitor_events(deployment_id,deal_id,height,position)")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_disputes(deployment_id TEXT NOT NULL,dispute_id TEXT NOT NULL,deal_id TEXT NOT NULL,active BOOLEAN NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(deployment_id,dispute_id))")
                statement.executeUpdate("CREATE INDEX IF NOT EXISTS monitor_dispute_deal ON monitor_disputes(deployment_id,deal_id,active)")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_vaults(deployment_id TEXT NOT NULL,vault_id TEXT NOT NULL,service_id TEXT NOT NULL,withdrawn BOOLEAN NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(deployment_id,vault_id))")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_pools(deployment_id TEXT NOT NULL,pool_id TEXT NOT NULL,dissolved BOOLEAN NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(deployment_id,pool_id))")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_issues(deployment_id TEXT NOT NULL,issue_key TEXT NOT NULL,rule TEXT NOT NULL,severity TEXT NOT NULL,deal_id TEXT,active BOOLEAN NOT NULL,last_height BIGINT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(deployment_id,issue_key))")
                statement.executeUpdate("CREATE INDEX IF NOT EXISTS monitor_issue_active ON monitor_issues(deployment_id,active,severity,last_height)")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_runtime(deployment_id TEXT NOT NULL,source TEXT NOT NULL,kind TEXT NOT NULL,object_id TEXT NOT NULL,observed_at BIGINT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(deployment_id,source,kind,object_id))")
                statement.executeUpdate("CREATE TABLE IF NOT EXISTS monitor_traces(source TEXT NOT NULL,trace_id TEXT NOT NULL,deployment_id TEXT NOT NULL,deal_id TEXT,refreshed_at BIGINT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(source,trace_id))")
                statement.executeUpdate("CREATE INDEX IF NOT EXISTS monitor_trace_deal ON monitor_traces(deployment_id,deal_id)")
            }
            connection.prepareStatement("INSERT INTO monitor_chain_cursor(deployment_id,height,node_height) VALUES(?,?,-1) ON CONFLICT(deployment_id) DO NOTHING").use {
                it.setString(1, deploymentId)
                it.setInt(2, startHeight - 1)
                it.executeUpdate()
            }
        }
    }

    @Synchronized
    override fun recordBlock(block: ChainBlock, snapshot: RosenIndexerSnapshot?) {
        if (cursorHeight() == block.height && cursorHeaderId() == block.id) return
        val current = requireProjection()
        try {
            block.transactions.forEachIndexed { position, transaction -> current.apply(transaction, position) }
            transaction {
                connection.prepareStatement("DELETE FROM monitor_chain_transactions WHERE deployment_id=? AND height=?").use {
                    it.setString(1, deploymentId); it.setInt(2, block.height); it.executeUpdate()
                }
                block.transactions.forEachIndexed { position, chainTransaction ->
                    connection.prepareStatement("INSERT INTO monitor_chain_transactions VALUES(?,?,?,?,?)").use {
                        it.setString(1, deploymentId); it.setInt(2, block.height); it.setInt(3, position)
                        it.setString(4, chainTransaction.id); it.setString(5, RosenStateCodec.encodeTransaction(chainTransaction)); it.executeUpdate()
                    }
                }
                upsertCursor(block.height, block.id)
                connection.prepareStatement("INSERT INTO monitor_chain_blocks VALUES(?,?,?) ON CONFLICT(deployment_id,height) DO UPDATE SET block_id=EXCLUDED.block_id").use {
                    it.setString(1, deploymentId); it.setInt(2, block.height); it.setString(3, block.id); it.executeUpdate()
                }
                if (snapshot != null) upsertSnapshot(block.height, snapshot)
                persistProjection(current)
                replaceChainIssuesTx(MonitorIssueRules.evaluate(manifest, current.deals.values, current.disputes.values, current.vaults.values, current.pools.values, current.events, block.height.toLong(), settings = issueSettings), block.height.toLong(), System.currentTimeMillis())
            }
        } catch (error: Throwable) {
            projection = null
            throw error
        }
    }

    @Synchronized
    override fun rollbackTo(height: Int, snapshot: RosenIndexerSnapshot) {
        try {
            transaction {
                connection.prepareStatement("DELETE FROM monitor_chain_transactions WHERE deployment_id=? AND height>?").use {
                    it.setString(1, deploymentId); it.setInt(2, height); it.executeUpdate()
                }
                connection.prepareStatement("DELETE FROM monitor_snapshots WHERE deployment_id=? AND height>?").use {
                    it.setString(1, deploymentId); it.setInt(2, height); it.executeUpdate()
                }
                connection.prepareStatement("DELETE FROM monitor_chain_blocks WHERE deployment_id=? AND height>?").use {
                    it.setString(1, deploymentId); it.setInt(2, height); it.executeUpdate()
                }
                upsertSnapshot(height, snapshot)
                upsertCursor(height, currentBlockId(height))
                connection.prepareStatement("UPDATE monitor_chain_cursor SET reorg_count=reorg_count+1 WHERE deployment_id=?").use {
                    it.setString(1, deploymentId); it.executeUpdate()
                }
                deleteProjection()
                val rebuilt = rebuildProjection()
                projection = rebuilt
                persistProjection(rebuilt)
                replaceChainIssuesTx(MonitorIssueRules.evaluate(manifest, rebuilt.deals.values, rebuilt.disputes.values, rebuilt.vaults.values, rebuilt.pools.values, rebuilt.events, height.toLong(), settings = issueSettings), height.toLong(), System.currentTimeMillis())
            }
        } catch (error: Throwable) {
            projection = null
            throw error
        }
    }

    private fun requireProjection(): MonitorProjection = projection ?: rebuildProjection().also { projection = it }

    private fun rebuildProjection(): MonitorProjection {
        val rebuilt = MonitorProjection(manifest, startHeight)
        connection.prepareStatement("SELECT payload FROM monitor_chain_transactions WHERE deployment_id=? ORDER BY height,position").use {
            it.setString(1, deploymentId)
            it.executeQuery().use { rs ->
                var position = 0
                var height = -1
                while (rs.next()) {
                    val chainTransaction = RosenStateCodec.decodeTransaction(rs.getString(1))
                    if (chainTransaction.height != height) {
                        height = chainTransaction.height
                        position = 0
                    }
                    rebuilt.apply(chainTransaction, position++)
                }
            }
        }
        return rebuilt
    }

    private fun persistProjection(current: MonitorProjection) {
        current.deals.values.forEach { deal ->
            connection.prepareStatement("INSERT INTO monitor_deals VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(deployment_id,deal_id) DO UPDATE SET state=EXCLUDED.state,vault_id=EXCLUDED.vault_id,service_id=EXCLUDED.service_id,source_chain=EXCLUDED.source_chain,source_asset=EXCLUDED.source_asset,destination_chain=EXCLUDED.destination_chain,destination_asset=EXCLUDED.destination_asset,commit_height=EXCLUDED.commit_height,disputed=EXCLUDED.disputed,payload=EXCLUDED.payload").use {
                it.setString(1, deploymentId); it.setString(2, deal.dealId); it.setString(3, deal.state.name); it.setString(4, deal.vaultId)
                it.setString(5, deal.serviceId); it.setInt(6, deal.sourceChain); it.setString(7, deal.sourceAsset)
                it.setInt(8, deal.destinationChain); it.setString(9, deal.destinationAsset); it.setLong(10, deal.commitHeight)
                it.setBoolean(11, deal.disputeKinds.isNotEmpty()); it.setString(12, json.encodeToString(MonitoredDeal.serializer(), deal)); it.executeUpdate()
            }
        }
        current.events.forEach { event ->
            connection.prepareStatement("INSERT INTO monitor_events VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(deployment_id,event_id) DO UPDATE SET payload=EXCLUDED.payload").use {
                it.setString(1, deploymentId); it.setString(2, event.eventId); it.setString(3, event.dealId); it.setString(4, event.objectId)
                it.setString(5, event.type); it.setLong(6, event.height); it.setInt(7, event.transactionPosition)
                it.setString(8, json.encodeToString(MonitorDealEvent.serializer(), event)); it.executeUpdate()
            }
        }
        current.disputes.values.forEach { dispute ->
            connection.prepareStatement("INSERT INTO monitor_disputes VALUES(?,?,?,?,?) ON CONFLICT(deployment_id,dispute_id) DO UPDATE SET active=EXCLUDED.active,payload=EXCLUDED.payload").use {
                it.setString(1, deploymentId); it.setString(2, dispute.disputeId); it.setString(3, dispute.dealId)
                it.setBoolean(4, dispute.currentBoxId != null); it.setString(5, json.encodeToString(MonitoredDispute.serializer(), dispute)); it.executeUpdate()
            }
        }
        current.vaults.values.forEach { vault ->
            connection.prepareStatement("INSERT INTO monitor_vaults VALUES(?,?,?,?,?) ON CONFLICT(deployment_id,vault_id) DO UPDATE SET service_id=EXCLUDED.service_id,withdrawn=EXCLUDED.withdrawn,payload=EXCLUDED.payload").use {
                it.setString(1, deploymentId); it.setString(2, vault.vaultId); it.setString(3, vault.serviceId)
                it.setBoolean(4, vault.withdrawn); it.setString(5, json.encodeToString(MonitoredVault.serializer(), vault)); it.executeUpdate()
            }
        }
        current.pools.values.forEach { pool ->
            connection.prepareStatement("INSERT INTO monitor_pools VALUES(?,?,?,?) ON CONFLICT(deployment_id,pool_id) DO UPDATE SET dissolved=EXCLUDED.dissolved,payload=EXCLUDED.payload").use {
                it.setString(1, deploymentId); it.setString(2, pool.poolId); it.setBoolean(3, pool.dissolved)
                it.setString(4, json.encodeToString(MonitoredPool.serializer(), pool)); it.executeUpdate()
            }
        }
    }

    private fun deleteProjection() {
        listOf("monitor_deals", "monitor_events", "monitor_disputes", "monitor_vaults", "monitor_pools").forEach { table ->
            connection.prepareStatement("DELETE FROM $table WHERE deployment_id=?").use { it.setString(1, deploymentId); it.executeUpdate() }
        }
    }

    override fun cursorHeight(): Int = transaction {
        connection.prepareStatement("SELECT height FROM monitor_chain_cursor WHERE deployment_id=?").use {
            it.setString(1, deploymentId); it.executeQuery().use { rs -> check(rs.next()); rs.getInt(1) }
        }
    }

    override fun cursorHeaderId(): String? = transaction {
        connection.prepareStatement("SELECT header_id FROM monitor_chain_cursor WHERE deployment_id=?").use {
            it.setString(1, deploymentId); it.executeQuery().use { rs -> check(rs.next()); rs.getString(1) }
        }
    }

    override fun blockIdAt(height: Int): String? = transaction {
        connection.prepareStatement("SELECT block_id FROM monitor_chain_blocks WHERE deployment_id=? AND height=?").use {
            it.setString(1, deploymentId); it.setInt(2, height); it.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
        }
    }

    override fun latestSnapshot(): RosenIndexerSnapshot? = transaction {
        connection.prepareStatement("SELECT payload FROM monitor_snapshots WHERE deployment_id=? ORDER BY height DESC LIMIT 1").use {
            it.setString(1, deploymentId); it.executeQuery().use { rs -> if (rs.next()) RosenStateCodec.decodeSnapshot(rs.getString(1)) else null }
        }
    }

    override fun snapshotAtOrBefore(height: Int): RosenIndexerSnapshot? = transaction {
        connection.prepareStatement("SELECT payload FROM monitor_snapshots WHERE deployment_id=? AND height<=? ORDER BY height DESC LIMIT 1").use {
            it.setString(1, deploymentId); it.setInt(2, height); it.executeQuery().use { rs -> if (rs.next()) RosenStateCodec.decodeSnapshot(rs.getString(1)) else null }
        }
    }

    override fun journalAfter(height: Int): List<ChainTransaction> = transaction {
        connection.prepareStatement("SELECT payload FROM monitor_chain_transactions WHERE deployment_id=? AND height>? ORDER BY height,position").use {
            it.setString(1, deploymentId); it.setInt(2, height)
            it.executeQuery().use { rs -> generateSequence { if (rs.next()) RosenStateCodec.decodeTransaction(rs.getString(1)) else null }.toList() }
        }
    }

    private fun upsertCursor(height: Int, headerId: String?) {
        connection.prepareStatement("INSERT INTO monitor_chain_cursor(deployment_id,height,header_id) VALUES(?,?,?) ON CONFLICT(deployment_id) DO UPDATE SET height=EXCLUDED.height,header_id=EXCLUDED.header_id").use {
            it.setString(1, deploymentId); it.setInt(2, height); it.setString(3, headerId); it.executeUpdate()
        }
    }

    private fun currentBlockId(height: Int): String? = connection.prepareStatement("SELECT block_id FROM monitor_chain_blocks WHERE deployment_id=? AND height=?").use {
        it.setString(1, deploymentId); it.setInt(2, height); it.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
    }

    private fun upsertSnapshot(height: Int, snapshot: RosenIndexerSnapshot) {
        connection.prepareStatement("INSERT INTO monitor_snapshots VALUES(?,?,?) ON CONFLICT(deployment_id,height) DO UPDATE SET payload=EXCLUDED.payload").use {
            it.setString(1, deploymentId); it.setInt(2, height); it.setString(3, RosenStateCodec.encodeSnapshot(snapshot)); it.executeUpdate()
        }
    }

    override fun allDeals(): List<MonitoredDeal> = queryPayloads("SELECT payload FROM monitor_deals WHERE deployment_id=?") {
        json.decodeFromString(MonitoredDeal.serializer(), it.getString(1))
    }

    override fun allEvents(): List<MonitorDealEvent> = queryPayloads("SELECT payload FROM monitor_events WHERE deployment_id=?") {
        json.decodeFromString(MonitorDealEvent.serializer(), it.getString(1))
    }

    override fun allDisputes(): List<MonitoredDispute> = queryPayloads("SELECT payload FROM monitor_disputes WHERE deployment_id=?") {
        json.decodeFromString(MonitoredDispute.serializer(), it.getString(1))
    }

    override fun allVaults(): List<MonitoredVault> = queryPayloads("SELECT payload FROM monitor_vaults WHERE deployment_id=?") {
        json.decodeFromString(MonitoredVault.serializer(), it.getString(1))
    }

    override fun allPools(): List<MonitoredPool> = queryPayloads("SELECT payload FROM monitor_pools WHERE deployment_id=?") {
        json.decodeFromString(MonitoredPool.serializer(), it.getString(1))
    }

    override fun allIssues(): List<MonitorIssue> = queryPayloads("SELECT payload FROM monitor_issues WHERE deployment_id=?") {
        json.decodeFromString(MonitorIssue.serializer(), it.getString(1))
    }

    @Synchronized
    override fun replaceChainIssues(evaluated: List<MonitorIssue>, height: Long, observedAt: Long) = transaction {
        replaceIssuesTx("chain:", evaluated, height, observedAt)
    }

    @Synchronized
    override fun replaceRuntimeIssues(evaluated: List<MonitorIssue>, height: Long, observedAt: Long) = transaction {
        replaceIssuesTx("runtime:", evaluated, height, observedAt)
    }

    private fun replaceChainIssuesTx(evaluated: List<MonitorIssue>, height: Long, observedAt: Long) =
        replaceIssuesTx("chain:", evaluated, height, observedAt)

    private fun replaceIssuesTx(prefix: String, evaluated: List<MonitorIssue>, height: Long, observedAt: Long) {
        val previous = mutableMapOf<String, MonitorIssue>()
        connection.prepareStatement("SELECT issue_key,payload FROM monitor_issues WHERE deployment_id=? AND issue_key LIKE ?").use {
            it.setString(1, deploymentId); it.setString(2, "$prefix%")
            it.executeQuery().use { rs -> while (rs.next()) previous[rs.getString(1)] = json.decodeFromString(MonitorIssue.serializer(), rs.getString(2)) }
        }
        val active = evaluated.mapTo(mutableSetOf()) { it.key }
        previous.forEach { (key, issue) ->
            if (key !in active && issue.active) upsertIssue(issue.copy(active = false, lastHeight = height, lastObservedAt = observedAt))
        }
        evaluated.forEach { issue ->
            val old = previous[issue.key]
            upsertIssue(issue.copy(firstHeight = old?.firstHeight ?: issue.firstHeight, firstObservedAt = old?.firstObservedAt ?: observedAt, lastHeight = height, lastObservedAt = observedAt))
        }
    }

    private fun upsertIssue(issue: MonitorIssue) {
        connection.prepareStatement("INSERT INTO monitor_issues VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(deployment_id,issue_key) DO UPDATE SET active=EXCLUDED.active,last_height=EXCLUDED.last_height,payload=EXCLUDED.payload").use {
            it.setString(1, deploymentId); it.setString(2, issue.key); it.setString(3, issue.rule); it.setString(4, issue.severity.name)
            it.setString(5, issue.dealId); it.setBoolean(6, issue.active); it.setLong(7, issue.lastHeight)
            it.setString(8, json.encodeToString(MonitorIssue.serializer(), issue)); it.executeUpdate()
        }
    }

    override fun nodeHeight(): Long = transaction {
        connection.prepareStatement("SELECT node_height FROM monitor_chain_cursor WHERE deployment_id=?").use {
            it.setString(1, deploymentId); it.executeQuery().use { rs -> check(rs.next()); rs.getLong(1) }
        }
    }

    override fun recordNodeHeight(height: Long) = transaction {
        connection.prepareStatement("UPDATE monitor_chain_cursor SET node_height=? WHERE deployment_id=?").use {
            it.setLong(1, height); it.setString(2, deploymentId); it.executeUpdate()
        }
        Unit
    }

    override fun reorgCount(): Long = transaction {
        connection.prepareStatement("SELECT reorg_count FROM monitor_chain_cursor WHERE deployment_id=?").use {
            it.setString(1, deploymentId); it.executeQuery().use { rs -> check(rs.next()); rs.getLong(1) }
        }
    }

    override fun runtimeSamples(dealId: String?): List<RuntimeSample> = if (dealId == null) {
        queryPayloads("SELECT payload FROM monitor_runtime WHERE deployment_id=?") { json.decodeFromString(RuntimeSample.serializer(), it.getString(1)) }
    } else {
        queryPayloads("SELECT payload FROM monitor_runtime WHERE deployment_id=?") { json.decodeFromString(RuntimeSample.serializer(), it.getString(1)) }
            .filter { it.objectId == dealId || it.dealId == dealId }
    }

    override fun recordRuntimeSample(sample: RuntimeSample) = transaction {
        connection.prepareStatement("INSERT INTO monitor_runtime VALUES(?,?,?,?,?,?) ON CONFLICT(deployment_id,source,kind,object_id) DO UPDATE SET observed_at=EXCLUDED.observed_at,payload=EXCLUDED.payload").use {
            it.setString(1, deploymentId); it.setString(2, sample.source); it.setString(3, sample.kind); it.setString(4, sample.objectId)
            it.setLong(5, sample.observedAt); it.setString(6, json.encodeToString(RuntimeSample.serializer(), sample)); it.executeUpdate()
        }
        Unit
    }

    override fun removeRuntimeSample(sample: RuntimeSample) = transaction {
        connection.prepareStatement("DELETE FROM monitor_runtime WHERE deployment_id=? AND source=? AND kind=? AND object_id=?").use {
            it.setString(1, deploymentId); it.setString(2, sample.source); it.setString(3, sample.kind); it.setString(4, sample.objectId); it.executeUpdate()
        }
        Unit
    }

    override fun traces(dealId: String?): List<CachedTrace> = if (dealId == null) {
        queryPayloads("SELECT payload FROM monitor_traces WHERE deployment_id=?") { json.decodeFromString(CachedTrace.serializer(), it.getString(1)) }
    } else {
        queryPayloads("SELECT payload FROM monitor_traces WHERE deployment_id=? AND deal_id=?", dealId) { json.decodeFromString(CachedTrace.serializer(), it.getString(1)) }
    }

    override fun putTrace(trace: CachedTrace) = transaction {
        connection.prepareStatement("INSERT INTO monitor_traces VALUES(?,?,?,?,?,?) ON CONFLICT(source,trace_id) DO UPDATE SET deployment_id=EXCLUDED.deployment_id,deal_id=EXCLUDED.deal_id,refreshed_at=EXCLUDED.refreshed_at,payload=EXCLUDED.payload").use {
            it.setString(1, trace.source); it.setString(2, trace.summary.traceId); it.setString(3, trace.summary.deploymentId)
            it.setString(4, trace.summary.dealId); it.setLong(5, trace.refreshedAt); it.setString(6, json.encodeToString(CachedTrace.serializer(), trace)); it.executeUpdate()
        }
        Unit
    }

    override fun trace(source: String, traceId: String): CachedTrace? = transaction {
        connection.prepareStatement("SELECT payload FROM monitor_traces WHERE source=? AND trace_id=?").use {
            it.setString(1, source); it.setString(2, traceId); it.executeQuery().use { rs -> if (rs.next()) json.decodeFromString(CachedTrace.serializer(), rs.getString(1)) else null }
        }
    }

    private fun <T> queryPayloads(sql: String, extra: String? = null, decode: (ResultSet) -> T): List<T> = transaction {
        connection.prepareStatement(sql).use {
            it.setString(1, deploymentId)
            if (extra != null) it.setString(2, extra)
            it.executeQuery().use { rs -> generateSequence { if (rs.next()) decode(rs) else null }.toList() }
        }
    }

    private fun <T> transaction(block: () -> T): T = synchronized(this) {
        try {
            val result = block()
            connection.commit()
            result
        } catch (error: Throwable) {
            connection.rollback()
            throw error
        }
    }

    override fun close() = connection.close()
}
