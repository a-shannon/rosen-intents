package p2pgate.rosen.monitor

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class PostgresMonitorStoreTest {
    @Test
    fun `history survives restart and reorg rebuilds canonical state`() {
        val postgres = EmbeddedPostgres.builder().start()
        val jdbc = postgres.getJdbcUrl("postgres", "postgres")
        val manifest = testMonitorManifest()
        try {
            val store = PostgresMonitorStore(jdbc, manifest = manifest, startHeight = 1)
            val fixture = MonitorFixture(store)
            fixture.bootstrap()
            fixture.commit()
            fixture.sourceReport()
            fixture.serviceMerge()
            store.recordNodeHeight(1220)
            val sample = RuntimeSample(store.deploymentId, "service", "closed", "service-deal", 1, true, "{}")
            store.recordRuntimeSample(sample)
            store.recordRuntimeSample(sample.copy(objectId = "open"))
            store.removeRuntimeSample(sample)
            store.close()

            val restored = PostgresMonitorStore(jdbc, manifest = manifest, startHeight = 1)
            assertEquals(MonitorDealState.SETTLED, restored.allDeals().single().state)
            assertEquals(3, restored.allEvents().count { it.dealId != null })
            assertEquals(1220L, restored.nodeHeight())
            assertEquals(listOf("open"), restored.runtimeSamples().map { it.objectId })
            restored.rollbackTo(21, fixture.snapshots.getValue(21))
            assertEquals(MonitorDealState.ACTIVE, restored.allDeals().single().state)
            assertEquals(1, restored.allEvents().count { it.type == "COMMIT" })
            assertEquals(0, restored.allEvents().count { it.type == "SERVICE_MERGE" })
            restored.close()

            val active = PostgresMonitorStore(jdbc, manifest = manifest, startHeight = 1)
            assertEquals(MonitorDealState.ACTIVE, active.allDeals().single().state)
            assertNull(active.allDeals().single().closedHeight)
            active.close()
        } finally {
            postgres.close()
        }
    }
}
