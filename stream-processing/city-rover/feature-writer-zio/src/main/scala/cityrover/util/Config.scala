package cityrover.util

import zio._
import zio.config._
import zio.config.magnolia._
import zio.config.typesafe.TypesafeConfigProvider

import java.io.File


// =============================================================================
// Typed configuration tree, mirroring src/main/resources/application.conf
// =============================================================================

/** Kafka consumer tuning for the writer's single-topic subscription
  * (the enriched topic).
  *
  * @param offsetReset           `"earliest"` (dev — read the full enriched
  *                              topic) or `"latest"` (production — only new
  *                              events). Overridden by
  *                              `KAFKA_CONSUMER_OFFSET_RESET`.
  * @param fetchMinBytes         minimum bytes before the broker returns a
  *                              fetch response. `1` = no batching (lowest
  *                              latency; the enriched rate is low).
  * @param fetchMaxWaitMs        max time the broker waits to accumulate
  *                              `fetchMinBytes` (idle ceiling).
  * @param isolationLevel        `"read_uncommitted"` (at-least-once — matches
  *                              the transform job's sink) or `"read_committed"`
  *                              (exactly-once — would gate visibility on the
  *                              transform's transaction commit).
  * @param partitionStreamParallelism  max parallelism for partition-level
  *                              streams — `plainStream` ignores it; kept for
  *                              future tuning.
  */
final case class KafkaConsumerConfig(
  offsetReset: String,
  fetchMinBytes: Int,
  fetchMaxWaitMs: Int,
  isolationLevel: String,
  partitionStreamParallelism: Int
)

/** The writer's Kafka config — the enriched topic + the consumer group.
  *
  *   - `enrichedTopic`: the transform job's output — `athlete-telemetry-enriched`
  *     (protobuf `EnrichedTelemetryEvent`, key = `athleteId` — the session ID).
  *   - `groupId`: `feature-writer-zio` — distinct from the transform job's
  *     `feature-transform-zio` (different topics, different groups, independent
  *     offsets).
  */
final case class KafkaConfig(
  bootstrapServers: String,
  enrichedTopic: String,
  groupId: String,
  consumer: KafkaConsumerConfig
)

/** DataStax Java Driver 4.x tuning.
  *
  * @param requestTimeoutSeconds     the per-statement request timeout. The
  *                                  writer uses `executeAsync` and relies on
  *                                  ZIO backpressure — a slow request times
  *                                  out (fails the stream) rather than
  *                                  accumulating.
  * @param maxRequestsPerConnection  the per-connection in-flight cap. The
  *                                  writer's own backpressure (ZIO Streams
  *                                  demand) limits the in-flight writes; this
  *                                  is the driver-side cap.
  * @param consistency               the write consistency level. `LOCAL_ONE`
  *                                  for the single-node dev cluster
  *                                  (SimpleStrategy, RF 1 — `LOCAL_QUORUM`
  *                                  needs 2 replicas); `LOCAL_QUORUM` for a
  *                                  multi-node cluster.
  */
final case class CassandraDriverConfig(
  requestTimeoutSeconds: Int,
  maxRequestsPerConnection: Int,
  consistency: String
)

/** Cassandra connection + table config.
  *
  *   - `contactPoints`: the contact points (comma-separated — `contactPointList`
  *     splits them). Inside `city-rover-net` the Cassandra container is
  *     reachable as `cassandra`; from the host it's `localhost` (the compose
  *     exposes 9042:9042).
  *   - `localDatacenter`: must match the cluster's DC (`datacenter1` in the
  *     single-DC dev install).
  *   - `keyspace` / `table`: `athlete_telemetry` / `athlete_features` — the
  *     per-(athlete_id, window_end_ts) table. The `athlete_id` is the **session
  *     ID** (`s1_walk`, `s2_high_resistance_bike`, …) — the partition key; the
  *     `window_end_ts` the clustering key (DESC — latest window first).
  *   - `username` / `password`: empty = no auth (dev). For prod, set the
  *     `CASSANDRA_USERNAME` / `CASSANDRA_PASSWORD` env vars.
  */
final case class CassandraConfig(
  contactPoints: String,
  port: Int,
  localDatacenter: String,
  keyspace: String,
  table: String,
  username: String,
  password: String,
  driver: CassandraDriverConfig
) {
  /** Contact points as a `List[String]`, split on comma. */
  def contactPointList: List[String] =
    contactPoints.split(",").map(_.trim).filter(_.nonEmpty).toList

  def hasAuth: Boolean = username.nonEmpty
}

/** Which writer-stage histograms to register.
  *
  * The writer's stages (mirroring the transform job's `MetricsRegisterConfig`
  * — the keys renamed from the old Flink-era `kafkaToFlink` to `kafkaToZio`):
  *   - `kafkaToZio`: `kafka_to_writer_ms` — the broker timestamp → the
  *     consumer parse (`t_src_ms − t1_ms`).
  *   - `queue`:      `queue_ms` — the parse → the sink start
  *     (`t_sink_start_ms − t_src_ms`).
  *   - `transform`:  `cassandra_write_ms` — the sink start → the Cassandra
  *     `executeAsync` completion (`t_sink_done_ms − t_sink_start_ms`).
  *   - `emit`:       not used by the writer (the writer doesn't produce to
  *     Kafka) — kept for parity with the transform job's config; set `false`.
  *   - `endToEnd`:   `latency_ms` — the broker timestamp → the Cassandra
  *     completion (`t_sink_done_ms − t1_ms`).
  */
final case class MetricsRegisterConfig(
  kafkaToZio: Boolean,
  queue: Boolean,
  transform: Boolean,
  emit: Boolean,
  endToEnd: Boolean
)

final case class MetricsConfig(
  enabled: Boolean,
  namespace: String,
  subgroup: String,
  httpPort: Int,
  histogramBucketsMs: List[Double],
  register: MetricsRegisterConfig
) {
  def buckets: Chunk[Double] = Chunk.fromIterable(histogramBucketsMs)
}

final case class AppAppConfig(
  logLevel: String,
  shutdownDrainTimeoutSeconds: Int
) {
  def shutdownDrainTimeout: Duration = shutdownDrainTimeoutSeconds.seconds
}

final case class AppConfig(
  kafka: KafkaConfig,
  cassandra: CassandraConfig,
  metrics: MetricsConfig,
  app: AppAppConfig
)

// =============================================================================
// ConfigLoader
// =============================================================================

object ConfigLoader {

  /** Descriptor derived by Magnolia from AppConfig, nested under "cityrover"
    * to match application.conf's top-level block.
    */
  private val appConfigDescriptor: Config[AppConfig] =
    deriveConfig[AppConfig].nested("cityrover")

  /** Load from application.conf on the classpath. */
  val live: ZLayer[Any, Config.Error, AppConfig] =
    ZLayer.fromZIO(
      read(appConfigDescriptor from TypesafeConfigProvider.fromResourcePath())
    )

  /** For tests: load from an explicit HOCON string. */
  def fromHoconString(hocon: String): ZLayer[Any, Config.Error, AppConfig] =
    ZLayer.fromZIO(
      read(appConfigDescriptor from TypesafeConfigProvider.fromHoconString(hocon))
    )

  /** For tests: load from an explicit file. */
  def fromFile(file: File): ZLayer[Any, Config.Error, AppConfig] =
    ZLayer.fromZIO(
      read(appConfigDescriptor from TypesafeConfigProvider.fromHoconFile(file))
    )

  // ---------------------------------------------------------------------------
  // Convenience accessors
  // ---------------------------------------------------------------------------

  val kafka: URIO[AppConfig, KafkaConfig] =
    ZIO.service[AppConfig].map(_.kafka)

  val consumer: URIO[AppConfig, KafkaConsumerConfig] =
    ZIO.service[AppConfig].map(_.kafka.consumer)

  val cassandra: URIO[AppConfig, CassandraConfig] =
    ZIO.service[AppConfig].map(_.cassandra)

  val cassandraDriver: URIO[AppConfig, CassandraDriverConfig] =
    ZIO.service[AppConfig].map(_.cassandra.driver)

  val metrics: URIO[AppConfig, MetricsConfig] =
    ZIO.service[AppConfig].map(_.metrics)

  val app: URIO[AppConfig, AppAppConfig] =
    ZIO.service[AppConfig].map(_.app)
}
