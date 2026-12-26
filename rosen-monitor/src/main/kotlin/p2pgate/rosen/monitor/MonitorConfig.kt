package p2pgate.rosen.monitor

import java.io.File
import java.util.Properties
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import p2pgate.rosen.offchain.RosenCanaryDescriptor

@Serializable
data class MonitorEndpointConfig(
    val name: String,
    val url: String,
    val readTokenEnv: String,
) {
    init {
        require(name.isNotBlank()) { "endpoint name is required" }
        require(url.startsWith("http://") || url.startsWith("https://")) { "endpoint URL must be HTTP(S)" }
        require(readTokenEnv.isNotBlank()) { "readTokenEnv is required" }
    }
}

@Serializable
data class MonitorIssueSettingsConfig(
    val minimumCollateral: Long = 1,
    val minimumDealTokens: Long = 2,
    val minimumNanoErg: Long = 2_000_000,
    val poolFormationWarningBlocks: Long = 20,
    val votingWarningBlocks: Long = 10,
    val finalizedDisputeWarningBlocks: Long = 2,
) {
    init {
        require(minimumCollateral >= 0 && minimumDealTokens >= 0 && minimumNanoErg >= 0)
        require(poolFormationWarningBlocks >= 0 && votingWarningBlocks >= 0 && finalizedDisputeWarningBlocks >= 0)
    }

    fun model() = MonitorIssueRules.Settings(
        minimumCollateral, minimumDealTokens, minimumNanoErg,
        poolFormationWarningBlocks, votingWarningBlocks, finalizedDisputeWarningBlocks,
    )
}

@Serializable
data class MonitorDeploymentConfig(
    val descriptorFile: String,
    val chainStartHeight: Int,
    val serviceAliases: Map<String, String> = emptyMap(),
    val services: List<MonitorEndpointConfig> = emptyList(),
    val operators: List<MonitorEndpointConfig> = emptyList(),
    val traces: List<MonitorEndpointConfig> = emptyList(),
    val issues: MonitorIssueSettingsConfig = MonitorIssueSettingsConfig(),
) {
    init {
        require(chainStartHeight >= 0) { "chainStartHeight must be non-negative" }
        val endpointNames = (services + operators + traces).map { it.name }
        require(endpointNames.distinct().size == endpointNames.size) { "runtime endpoint names must be unique per deployment" }
    }
}

@Serializable
data class MonitorConfigFile(val deployments: List<MonitorDeploymentConfig>) {
    init {
        require(deployments.isNotEmpty()) { "at least one deployment is required" }
        require(deployments.map { it.descriptorFile }.distinct().size == deployments.size) { "descriptor files must be unique" }
    }
}

data class LoadedMonitorDeployment(
    val config: MonitorDeploymentConfig,
    val descriptor: RosenCanaryDescriptor,
)

class MonitorConfig(
    val deployments: List<LoadedMonitorDeployment>,
    val ergoNodeUrl: String,
    val ergoNodeApiKey: String?,
    val jdbcUrl: String,
    val jdbcProperties: Properties,
    val httpHost: String,
    val httpPort: Int,
    val readToken: String,
    val snapshotIntervalBlocks: Int,
    val syncPollMs: Long,
    val runtimePollMs: Long,
    val runtimeStaleAfterMs: Long,
    val missingTraceGraceSeconds: Long,
) {
    init {
        require(ergoNodeUrl.isNotBlank() && jdbcUrl.startsWith("jdbc:postgresql:"))
        require(httpPort in 1..65535 && readToken.length >= 32)
        require(snapshotIntervalBlocks > 0 && syncPollMs >= 100 && runtimePollMs >= 100 && runtimeStaleAfterMs > 0)
        require(missingTraceGraceSeconds >= 0)
        require(deployments.map { it.descriptor.deploymentId }.distinct().size == deployments.size) { "deployment ids must be unique" }
    }

    companion object {
        fun fromEnv(env: Map<String, String> = System.getenv()): MonitorConfig {
            fun required(name: String) = env[name]?.takeIf { it.isNotBlank() } ?: error("required environment variable $name is not set")
            val configFile = Json.decodeFromString(MonitorConfigFile.serializer(), File(required("MONITOR_CONFIG")).readText())
            val deployments = configFile.deployments.map { deployment ->
                val descriptor = Json.decodeFromString(RosenCanaryDescriptor.serializer(), File(deployment.descriptorFile).readText())
                descriptor.validate()
                LoadedMonitorDeployment(deployment, descriptor)
            }
            val properties = Properties().apply {
                setProperty("user", required("POSTGRES_USER"))
                setProperty("password", required("POSTGRES_PASSWORD"))
            }
            return MonitorConfig(
                deployments,
                required("ERGO_NODE_URL").trimEnd('/'),
                env["ERGO_NODE_API_KEY"],
                required("POSTGRES_JDBC_URL"),
                properties,
                env["MONITOR_HTTP_HOST"] ?: "127.0.0.1",
                env["MONITOR_HTTP_PORT"]?.toIntOrNull() ?: 9100,
                required("MONITOR_READ_TOKEN"),
                env["CHAIN_SNAPSHOT_INTERVAL_BLOCKS"]?.toIntOrNull() ?: 100,
                env["CHAIN_SYNC_POLL_MS"]?.toLongOrNull() ?: 2_000,
                env["MONITOR_RUNTIME_POLL_MS"]?.toLongOrNull() ?: 5_000,
                env["MONITOR_RUNTIME_STALE_MS"]?.toLongOrNull() ?: 30_000,
                env["MONITOR_MISSING_TRACE_GRACE_SECONDS"]?.toLongOrNull() ?: 300,
            )
        }
    }
}
