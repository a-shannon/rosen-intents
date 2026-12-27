package p2pgate.rosen.offchain

import java.util.concurrent.CompletableFuture
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import p2pgate.contracts.SigmaBridge

class AvlRegistryTest {
    private val poolId = "aa".repeat(32)
    private val vaultId = "bb".repeat(32)
    private val manifest = DeploymentManifest(
        deploymentId = ByteArray(32) { 4 },
        poolScriptHash = "pool", vaultScriptHash = "vault", dealScriptHash = "deal", disputeScriptHash = "dispute", permitScriptHash = "permit",
        actionScripts = emptyMap(), admitOperatorActionNft = "admit", sourceReportActionNft = "report", openDisputeActionNft = "open",
        operatorRsnStake = 50_000, operatorErgStake = 500_000_000, rsnTokenId = "ee".repeat(32),
        emptyTree = SigmaBridge.avlDigest(SigmaBridge.avlEmptyInsertOnly(40, 32).tree()),
        dealMinNanoErg = 1_000_000, disputeMinNanoErg = 1_000_000, settlementReserve = 5_000_000,
        vaultMinNanoErg = 1_000_000, trackerMinNanoErg = 1_000_000, permitMinNanoErg = 1_000_000,
        uiRecipientHash = ByteArray(32) { 8 },
    )
    private val poolGenesis = RosenBox(
        "pool", "pool", 10_000_000, 1, listOf(RosenToken(poolId, 1), RosenToken("dd".repeat(32), 100), RosenToken("ff".repeat(32), manifest.initialOperatorTokens)),
        mapOf(4 to BytesListValue(List(8) { ByteArray(0) }), 5 to TreeValue(manifest.emptyTree), 6 to LongsValue(listOf(0, 5, 180, 50_000, 500_000_000))),
    )
    private var vault = vault(lastNonce = -1, manifest.vaultEmptyTree)
    private var tracker = poolGenesis.copy(
        tokens = poolGenesis.tokens.take(2), registers = poolGenesis.registers + (6 to LongsValue(listOf(8, 5, 180, 50_000, 500_000_000))),
    )
    private val journal = mutableListOf(ChainTransaction("genesis", 1, emptyList(), emptyList(), listOf(vault, poolGenesis)))

    @Test
    fun `every commit of a vault can be proven after a restart`() {
        repeat(4) { nonce ->
            val restarted = VaultAvlRegistry(manifest).apply { rebuild(journal) }
            // prepareCommit checks its proof against the tree in the vault box.
            confirmCommit(terms(nonce), restarted.prepareCommit(vault, terms(nonce)).digest)
        }
    }

    @Test
    fun `an unconfirmed commit does not change the vault tree`() {
        val registry = VaultAvlRegistry(manifest).apply { rebuild(journal) }
        val first = registry.prepareCommit(vault, terms(0))
        assertContentEquals(first.digest, registry.prepareCommit(vault, terms(0)).digest)
        registry.apply(confirmCommit(terms(0), first.digest))
        registry.prepareCommit(vault, terms(1))
    }

    @Test
    fun `every dispute of a pool can be proven`() {
        val running = PoolAvlRegistry(manifest).apply { rebuild(journal) }
        // The keys start with the vault id and do not arrive in ascending order.
        listOf(9, 3, 12, 1).map(::deal).forEach { deal ->
            val restarted = PoolAvlRegistry(manifest).apply { rebuild(journal) }
            val digest = insertDispute(restarted, deal)
            assertContentEquals(digest, insertDispute(running, deal))
            running.apply(confirmDispute(deal, digest))
        }
    }

    @Test
    fun `an unconfirmed dispute does not change the pool tree`() {
        val registry = PoolAvlRegistry(manifest).apply { rebuild(journal) }
        insertDispute(registry, deal(9))
        registry.apply(confirmDispute(deal(3), insertDispute(registry, deal(3))))
        insertDispute(registry, deal(9))
    }

    @Test
    fun `second dispute of a deal proves the entry of the first one`() {
        val registry = PoolAvlRegistry(manifest).apply { rebuild(journal) }
        listOf(3, 9).map(::deal).forEach { registry.apply(confirmDispute(it, insertDispute(registry, it))) }
        val helper = registry.helper(poolId)
        assertContentEquals(deal(3).originId(), helper.lookupValue(deal(3).disputeKey()))
        val verifier = SigmaBridge.avlVerifier(tracker.tree(5), helper.proof(), 40, 32)
        assertContentEquals(deal(3).originId(), SigmaBridge.avlLookup(verifier, deal(3).disputeKey()))
        assertContentEquals(tracker.tree(5), SigmaBridge.avlDigest(helper.tree()))
    }

    @Test
    fun `disputes can be prepared at the same time`() {
        val registry = PoolAvlRegistry(manifest).apply { rebuild(journal) }
        listOf(3, 9).map(::deal).forEach { registry.apply(confirmDispute(it, insertDispute(registry, it))) }
        val tree = tracker.tree(5)
        val first = registry.helper(poolId)
        first.insert(deal(5).disputeKey(), deal(5).originId())
        registry.apply(confirmDispute(deal(12), insertDispute(registry, deal(12))))
        val verifier = SigmaBridge.avlVerifier(tree, first.proof(), 40, 32)
        assertTrue(SigmaBridge.avlInsert(verifier, deal(5).disputeKey(), deal(5).originId()))
        assertContentEquals(SigmaBridge.avlVerifierDigest(verifier), updatedTree(first))
    }

    @Test
    fun `a pool helper is complete while the chain is synchronized`() {
        val registry = PoolAvlRegistry(manifest).apply { rebuild(journal) }
        (1..100).map(::deal).forEach { registry.apply(confirmDispute(it, insertDispute(registry, it))) }
        assertConfirmedTrees(registry) { registry.helper(poolId) }
    }

    @Test
    fun `a vault helper is complete while the chain is synchronized`() {
        val registry = VaultAvlRegistry(manifest).apply { rebuild(journal) }
        repeat(100) { nonce -> registry.apply(confirmCommit(terms(nonce), registry.prepareCommit(vault, terms(nonce)).digest)) }
        assertConfirmedTrees(registry) { registry.helper(vaultId) }
    }

    /** Synchronizes the journal again and again while other threads take helpers. */
    private fun assertConfirmedTrees(registry: ChainAvlRegistry, helper: () -> SigmaBridge.AvlInsertHelper) {
        val (old, new) = journal.chunked(journal.size / 2 + 1)
        val trees = (listOf(old.last()) + new).map { it.outputs.single().tree(5).toHex() }
        val readers = List(4) {
            CompletableFuture.runAsync {
                repeat(100) { assertTrue(SigmaBridge.avlDigest(helper().tree()).toHex() in trees, "not a confirmed tree") }
            }
        }
        do {
            registry.rebuild(old)
            new.forEach(registry::apply)
        } while (!readers.all { it.isDone })
        readers.forEach { it.get() }
    }

    /** Inserts a dispute as the operator and the service do, and checks the proof as the contract does. */
    private fun insertDispute(registry: PoolAvlRegistry, deal: RosenBox): ByteArray {
        val helper = registry.helper(poolId)
        assertNull(helper.lookupValue(deal.disputeKey()), "the tree already contains the dispute")
        helper.insert(deal.disputeKey(), deal.originId())
        val verifier = SigmaBridge.avlVerifier(tracker.tree(5), helper.proof(), 40, 32)
        check(SigmaBridge.avlInsert(verifier, deal.disputeKey(), deal.originId())) { "pool AVL proof does not match on-chain tree" }
        return updatedTree(helper).also { assertContentEquals(SigmaBridge.avlVerifierDigest(verifier), it) }
    }

    private fun updatedTree(helper: SigmaBridge.AvlInsertHelper) =
        SigmaBridge.avlDigest(helper.tree().updateDigest(SigmaBridge.collFrom(helper.digest())))

    private fun confirmDispute(deal: RosenBox, digest: ByteArray): ChainTransaction {
        val next = tracker.copy(registers = tracker.registers + (5 to TreeValue(digest)))
        val action = RosenBox("action", "openScript", 1_000_000, 1, listOf(RosenToken("open", 1)), emptyMap())
        val transaction = ChainTransaction(
            "open-${deal.id}", 2, listOf(deal, deal, action, tracker), emptyList(), listOf(next), context = mapOf(0 to mapOf(4 to byteArrayOf(0))),
        )
        tracker = next
        return transaction.also(journal::add)
    }

    private fun confirmCommit(terms: RosenDealTerms, digest: ByteArray): ChainTransaction {
        val next = vault(terms.nonce, digest)
        val transaction = ChainTransaction(
            "commit-${terms.nonce}", 2, listOf(vault), emptyList(), listOf(next), context = mapOf(0 to mapOf(0 to byteArrayOf(0), 1 to terms.encode())),
        )
        vault = next
        return transaction.also(journal::add)
    }

    private fun vault(lastNonce: Long, tree: ByteArray) = RosenBox(
        "vault-$lastNonce", "vault", 100_000_000, 1, listOf(RosenToken(vaultId, 1)), mapOf(5 to TreeValue(tree), 6 to LongValue(lastNonce)),
    )

    private fun terms(nonce: Int) = RosenDealTerms(
        vaultId.hexToBytes(), nonce.toLong(), 1, ByteArray(32) { 1 }, ByteArray(32) { 2 }, ByteArray(32) { 3 }, ByteArray(32) { 4 }, 1_000_000,
        2, ByteArray(32) { 5 }, ByteArray(32) { 6 }, 950_000, 100, poolId.hexToBytes(), poolId.hexToBytes(), 100_000, 2_000_000,
    )

    private fun deal(vault: Int) = RosenBox(
        "%02x".format(vault).repeat(32), "deal", 5_000_000, 1, emptyList(),
        mapOf(6 to BytesListValue(listOf(ByteArray(32) { vault.toByte() })), 7 to LongsValue(listOf(0)), 8 to BytesValue(ByteArray(0))),
    )
}
