package p2pgate.rosen.operator

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpStatusCode
import java.math.BigInteger
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import p2pgate.rosen.evidence.EvidenceWatch
import p2pgate.rosen.evidence.EvidenceWatchStatus
import p2pgate.rosen.evidence.InMemoryEvidenceWatchStore
import p2pgate.rosen.offchain.*
import p2pgate.rosen.offchain.nostr.DissolveStamp
import p2pgate.rosen.offchain.nostr.NostrGateway
import p2pgate.rosen.offchain.nostr.PrivateNostrMessenger

@OptIn(ExperimentalCoroutinesApi::class)
class OperatorAutomationTest {
    @Test
    fun `a vote waits for its block without errors`() = runTest {
        val operator = Operator(this)
        operator.block(1000)
        operator.unavailable = "/transactions/unconfirmed"
        operator.block(1001)
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.BROADCAST), operator.actions())
        assertEquals(emptyList(), operator.errors())

        operator.unavailable = "/info"
        operator.mempool.clear()
        operator.block(1002)
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.BROADCAST), operator.actions())

        operator.unavailable = null
        operator.block(1003, transaction = operator.lastTransaction(), votes = 1)
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.CONFIRMED), operator.actions())
        assertEquals(emptyList(), operator.errors())
    }

    @Test
    fun `a vote is repeated when another vote spends the dispute first`() = runTest {
        val operator = Operator(this)
        operator.block(1000)
        operator.mempool.clear()
        operator.block(1001, disputeId = "dispute-2")
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.BROADCAST, OperatorActionType.VOTE to OutboxState.FAILED), operator.actions())
        assertEquals("dispute-2", operator.lastTransaction().inputs.first().id)
        assertEquals(emptyList(), operator.errors())
    }

    @Test
    fun `a finalization is repeated for the next block`() = runTest {
        val operator = Operator(this)
        operator.block(1090)
        operator.mempool.clear()
        operator.block(1091)
        assertEquals(
            listOf(OperatorActionType.FINALIZE_DISPUTE to OutboxState.BROADCAST, OperatorActionType.FINALIZE_DISPUTE to OutboxState.FAILED),
            operator.actions(),
        )
        assertEquals(1092, operator.lastTransaction().height)
        assertEquals(emptyList(), operator.errors())
    }

    @Test
    fun `a refused vote is tried again only in the next block`() = runTest {
        val operator = Operator(this)
        operator.refusals = 1
        operator.block(1000)
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.FAILED), operator.actions())
        assertEquals(listOf("refused by the node"), operator.errors())

        operator.block(1001)
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.BROADCAST, OperatorActionType.VOTE to OutboxState.FAILED), operator.actions())
        assertEquals(listOf("refused by the node"), operator.errors())
    }

    @Test
    fun `a vote in a block that is not synchronized yet is not repeated`() = runTest {
        val operator = Operator(this)
        operator.block(1000)
        operator.block(1001)
        operator.arrivingBlock = "block-1002"
        advanceTimeBy(10_000)
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.BROADCAST), operator.actions())

        operator.block(1002, transaction = operator.lastTransaction(), votes = 1)
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.CONFIRMED), operator.actions())
        assertEquals(emptyList(), operator.errors())
    }

    @Test
    fun `a vote in another block of the same height is not repeated`() = runTest {
        val operator = Operator(this)
        operator.block(1000)
        operator.block(1001)
        operator.arrivingBlock = "another-block-1001"
        advanceTimeBy(10_000)
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.BROADCAST), operator.actions())

        operator.reorganize(1001..1002, operator.lastTransaction())
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.CONFIRMED), operator.actions())
        assertEquals(emptyList(), operator.errors())
    }

    @Test
    fun `a reorganization does not repeat a vote in the mempool or in the new chain`() = runTest {
        val operator = Operator(this)
        operator.block(1000)
        operator.reorganize(1000..1001)
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.BROADCAST), operator.actions())

        operator.mempool.clear()
        operator.reorganize(1000..1002, operator.lastTransaction())
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.CONFIRMED), operator.actions())
        assertEquals(emptyList(), operator.errors())
    }

    @Test
    fun `a vote that a reorganization drops is repeated`() = runTest {
        val operator = Operator(this)
        operator.block(1000)
        operator.mempool.clear()
        operator.reorganize(1000..1001)
        assertEquals(listOf(OperatorActionType.VOTE to OutboxState.BROADCAST, OperatorActionType.VOTE to OutboxState.REORGED), operator.actions())
        assertEquals(emptyList(), operator.errors())
    }

    /** An operator with one dispute, voting deadline at height 1080. */
    private class Operator(private val scope: TestScope) {
        val mempool = mutableSetOf<String>()
        var refusals = 0
        /** Requests that start with this path fail. */
        var unavailable: String? = null
        /** The node receives this block, with all waiting transactions, when it is asked for its mempool. */
        var arrivingBlock: String? = null
        private var lastBlock: String? = null
        private val fork = mutableMapOf<Int, ChainBlock>()
        private val poolId = "01".repeat(32)
        private val dealId = "05".repeat(32)
        private val store = InMemoryOperatorStore()
        private val runtime = OperatorRuntimeState("04".repeat(32), poolId, 0, setOf(OperatorRole.ATTESTATION), readOnly = false, relaysRequired = 0)
        private val indexer = RosenIndexer(operatorTestManifest())
        private val outbox = ActionOutbox(store, approvalExpirySeconds = 60)
        private var built = 0

        private val transactions = object : ControlTransactionFactory {
            override suspend fun openDispute(dealId: String, reportKind: Int, stateVersion: Int) = error("not automatic")
            override suspend fun vote(dealId: String, eventDigest: ByteArray, stateVersion: Int) = spend(stateVersion, "permit")
            override suspend fun finalizeDispute(dealId: String, paidDigest: ByteArray?, stateVersion: Int) = spend(stateVersion)
            override suspend fun dissolveStamp(stateVersion: Int) = error("not automatic")
            override suspend fun dissolvePool(stamps: List<DissolveStamp>, stateVersion: Int) = error("not automatic")

            private fun spend(stateVersion: Int, vararg others: String) = operatorEmptyTransaction(stateVersion + 1, "transaction-${built++}").let { tx ->
                tx.copy(inputs = listOf(indexer.disputes.values.single().box) + others.map { tx.inputs.single().copy(id = it) } + tx.inputs)
            }
        }
        private val executor = object : TransactionExecutor {
            override suspend fun execute(action: ActionRecord): ActionRecord {
                outbox.markSigned(action.id, "00", "{}", action.transaction.id)
                if (refusals-- > 0) {
                    outbox.markFailed(action.id, "refused by the node")
                    error("refused by the node")
                }
                mempool += action.transaction.id
                return outbox.markBroadcast(action.id, action.transaction.id)
            }
            override suspend fun retry(actionId: String) = error("not automatic")
        }

        init {
            val chain = object : ErgoChainGateway {
                override suspend fun fullHeight() = fork.keys.maxOrNull() ?: store.cursorHeight()
                override suspend fun headerIdAt(height: Int) = fork[height]?.id ?: store.blockIdAt(height)!!
                override suspend fun blockAt(height: Int) = fork.getValue(height)
            }
            val node = RosenErgoNode("http://node", HttpClient(MockEngine) {
                engine {
                    dispatcher = UnconfinedTestDispatcher(scope.testScheduler)
                    addHandler { request ->
                        val path = request.url.encodedPath
                        if (unavailable?.let(path::startsWith) == true) return@addHandler respond("{}", HttpStatusCode.ServiceUnavailable)
                        if (path == "/info") return@addHandler respond("""{"bestFullHeaderId":"${lastBlock ?: store.cursorHeaderId()}"}""")
                        if (arrivingBlock != null) {
                            lastBlock = arrivingBlock
                            arrivingBlock = null
                            mempool.clear()
                        }
                        val found = path.startsWith("/transactions/unconfirmed/byTransactionId/") && path.substringAfterLast('/') in mempool
                        respond("{}", if (found) HttpStatusCode.OK else HttpStatusCode.NotFound)
                    }
                }
            })
            val watches = InMemoryEvidenceWatchStore()
            watches.register(EvidenceWatch(
                "monero", dealId, ByteArray(0), "address", ByteArray(32), ByteArray(32), 0, 1uL, Long.MAX_VALUE, 10,
                status = EvidenceWatchStatus.SIGNED, eventDigest = "09".repeat(32),
            ))
            val gateway = NostrGateway(emptyList(), worker = { _, _ -> })
            val nostr = OperatorNostrWorker(
                emptyList(), gateway, PrivateNostrMessenger(gateway, BigInteger.ONE), BigInteger.ONE, store, runtime, indexer, null, null,
            )
            record(999, null, "dispute-1", 0)
            OperatorDaemon(
                OperatorConfig.fromEnv(OperatorConfigTest().requiredEnv() + ("ROSEN_ROLES" to "attestation")), indexer, store, runtime,
                ChainSynchronizer(indexer, store, chain, 1, 100), node, nostr, watches, null, transactions, outbox, executor, ByteArray(33),
            ).start(scope.backgroundScope)
        }

        /** Adds a block and lets the operator work until shortly before the next one. */
        fun block(height: Int, transaction: ChainTransaction? = null, disputeId: String = "dispute-1", votes: Int = 0) {
            lastBlock = null
            record(height, transaction, disputeId, votes)
            scope.advanceTimeBy(60_000)
        }

        /** Replaces the last blocks. The first new block contains the transaction. */
        fun reorganize(heights: IntRange, transaction: ChainTransaction? = null) {
            val chain = "fork-${heights.last}"
            lastBlock = null
            heights.forEach { height ->
                val parent = if (height == heights.first) "block-${height - 1}" else "$chain-${height - 1}"
                fork[height] = ChainBlock("$chain-$height", parent, height, if (height == heights.first) listOfNotNull(transaction?.copy(height = height)) else emptyList())
            }
            scope.advanceTimeBy(60_000)
        }

        fun actions() = store.listActions(10, 0).sortedByDescending { it.stateVersion }.map { it.type to it.state }
        fun lastTransaction() = store.listActions(10, 0).maxBy { it.stateVersion }.transaction
        fun errors() = store.recentAudit(100).map { it.result }

        private fun record(height: Int, transaction: ChainTransaction?, disputeId: String, votes: Int) {
            val dispute = RosenBox(
                disputeId, "dispute", 1_000_000, 900, listOf(RosenToken("02".repeat(32), 1)),
                mapOf(
                    6 to LongsValue(listOf(900, 1080, 0, 0, 0)), 7 to BytesListValue(listOf(poolId.hexToBytes(), dealId.hexToBytes())),
                    8 to BytesListValue(List(8) { if (it < votes) ByteArray(32) { 9 } else ByteArray(0) }),
                ),
            )
            store.recordBlock(
                ChainBlock("block-$height", "block-${height - 1}", height, listOfNotNull(transaction)),
                RosenIndexerSnapshot(emptyMap(), emptyMap(), emptyMap(), mapOf(dispute.id to TrackedDispute(dispute)), emptyMap(), height),
            )
        }
    }
}
