package cityrover.util

import zio._
import zio.config._
import zio.config.magnolia._
import zio.config.typesafe.TypesafeConfigProvider

import java.io.File


// =============================================================================
// Typed configuration tree, mirroring src/main/resources/application.conf
// =============================================================================

final case class KafkaConsumerConfig(
  offsetReset: String,
  fetchMinBytes: Int,
  fetchMaxWaitMs: Int,
  /** Max parallelism for partition-level streams. Used only if the
    * pipeline uses `partitionedStream`; `plainStream` ignores it.
    * Kept for future throughput tuning.
    */
  partitionStreamParallelism: Int
)

final case class KafkaProducerConfig(
  acks: String,
  lingerMs: Int,
  compressionType: String,
  retries: Int,
  maxInFlightRequestsPerConnection: Int
)

/** Kafka topics for the two-stream pipeline.
  *
  *   - `spatialTopic`: raw spatial telemetry (protobuf `Telemetry`,
  *     from rover-simulator via Kafka Connect). The wire still uses
  *     `roverId`; the transform job renames it to `athleteId` at the
  *     `Consumer.scala` boundary.
  *   - `physioTopic`: raw physiological telemetry (protobuf
  *     `PhysioTelemetry`, from Wrist PPG via the JDBC connector and
  *     a JSON→protobuf converter).
  *   - `enrichedTopic`: the joined, single-window `EnrichedTelemetryEvent`
  *     produced by the transform job (protobuf, key = `athleteId`).
  *
  * The legacy `rawTopic` field is gone — it was the spatial topic's
  * previous name. The rename to `spatialTopic` makes the two-stream
  * design explicit.
  */
final case class KafkaConfig(
  bootstrapServers: String,
  spatialTopic: String,
  physioTopic: String,
  enrichedTopic: String,
  groupId: String,
  consumer: KafkaConsumerConfig,
  producer: KafkaProducerConfig
)

/** Single tumbling window configuration.
  *
  * The previous four-window design (5s / 30s / 1m / 5m) is collapsed
  * to a single window. The window size is configurable; all aggregate
  * features are computed over the same window.
  *
  * `allowedLatenessMs` and `idlenessMs` mirror the Flink job's
  * `forBoundedOutOfOrderness` and `withIdleness` settings. The
  * `maxPendingWindowsPerRover` field is removed — with a single
  * window, the per-athlete pending-window count is naturally bounded
  * by the join buffer's `idlenessMs` eviction.
  */
final case class WindowConfig(
  sizeMs: Long,
  allowedLatenessMs: Long,
  idlenessMs: Long
) {
  def size: Duration            = sizeMs.millis
  def allowedLateness: Duration = allowedLatenessMs.millis
  def idleness: Duration        = idlenessMs.millis
}

/** Per-athlete session offsets from `T0` (the first spatial event's ts).
  *
  * The Wrist PPG dataset's physiological stream carries session-relative
  * timestamps (`time_sec * 1000`). To join it with the spatial stream's
  * epoch-ms timestamps, both must share a timeline. The transform job's
  * `PhysioAligner` maps each physio event to epoch-ms as:
  *
  *   ts_epoch_ms = T0 + sessionOffset(athleteId) + native_ts
  *
  * where `sessionOffset(athleteId)` is this config's value, in
  * milliseconds. Typical setup for the Wrist PPG dataset (sessions
  * spaced 10 minutes apart):
  *
  * {{{
  * cityrover.alignment {
  *   session-offsets {
  *     "walking-session-1" = 0
  *     "running-session-1" = 600000      # 10 minutes
  *     "cycling-session-1" = 1200000     # 20 minutes
  *   }
  * }
  * }}}
  *
  * If an `athleteId` is not in the map, `PhysioAligner` defaults its
  * offset to `0L` (the session is assumed to start at `T0`).
  */
final case class AlignmentConfig(
  sessionOffsets: Map[String, Long]
)

/** Checkpoint configuration — MinIO/S3 settings for the per-athlete
  * snapshot store.
  *
  * The transform job snapshots each athlete's `WindowState` to a
  * MinIO/S3 bucket, per the per-fiber checkpointing design. The
  * `CheckpointStore.layer` uses `endpoint`, `accessKey`, `secretKey`,
  * `region`, `bucket`, `prefix`; the `CheckpointCoordinator` uses
  * `interval` (via the `CheckpointPolicy`) and `jobVersion`.
  *
  * **MinIO specifics** (from `docker-compose.city-rover.yml`):
  *   - `endpoint`: `http://minio:9002` (the S3 API port inside the
  *     `city-rover-net` network; from the host it's `localhost:9002`).
  *   - `accessKey` / `secretKey`: `minioadmin` / `minioadmin` (the
  *     MinIO root credentials — MinIO's `MINIO_ROOT_USER` /
  *     `MINIO_ROOT_PASSWORD` double as the S3 credentials).
  *   - `region`: MinIO ignores the region, but the AWS SDK requires
  *     one. `us-east-1` is the conventional placeholder.
  *   - `bucket`: `cityrover-checkpoints` — must be created by
  *     `minio-setup` (the compose's `mc mb` line). `putObject` doesn't
  *     auto-create the bucket.
  *   - `prefix`: `transform` — the transform job's snapshots live under
  *     `cityrover-checkpoints/transform/`. A writer job, if it ever
  *     checkpoints, would use a different prefix (e.g. `writer`) to
  *     avoid collisions.
  *
  * **`intervalMs`** is a `Long` (milliseconds) rather than a
  * `zio.Duration`. The compose passes it as an env var
  * (`CHECKPOINT_INTERVAL_MS: 30000`); `Long` is unambiguous, while
  * `Duration`'s HOCON reader may not parse the env-var string
  * reliably. The `CheckpointConfig.interval` accessor converts to
  * `Duration` for the `CheckpointPolicy`.
  *
  * **`jobVersion`** is the code hash / schema version. A checkpoint
  * whose `jobVersion` doesn't match the running job is rejected —
  * the state may be from an incompatible schema. Bump it when the
  * `WindowState` shape changes.
  *
  * @param intervalMs  fixed snapshot interval in ms (the policy's
  *                    baseline; the adaptive policy is a separate
  *                    `CheckpointPolicy` implementation)
  * @param endpoint    the MinIO/S3 endpoint URL (e.g. `http://minio:9002`)
  * @param accessKey   the S3 access key (MinIO credential)
  * @param secretKey   the S3 secret key (MinIO credential)
  * @param region      the AWS region (MinIO ignores it; `us-east-1` is
  *                    the conventional placeholder)
  * @param bucket      the S3 bucket name (must exist)
  * @param prefix      the key prefix under the bucket (e.g. `transform`)
  * @param jobVersion  the job's code hash / schema version
  */
final case class CheckpointConfig(
  intervalMs: Long,
  endpoint: String,
  accessKey: String,
  secretKey: String,
  region: String,
  bucket: String,
  prefix: String,
  jobVersion: String
) {
  def interval: Duration = intervalMs.millis
}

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
  window: WindowConfig,
  alignment: AlignmentConfig,
  checkpoint: CheckpointConfig, 
  metrics: MetricsConfig,
  app: AppAppConfig
)

// =============================================================================
// ConfigLoader
// =============================================================================

object ConfigLoader {

  private val appConfigDescriptor: Config[AppConfig] =
    deriveConfig[AppConfig].nested("cityrover")

  val live: ZLayer[Any, Config.Error, AppConfig] =
    ZLayer.fromZIO(
      read(appConfigDescriptor from TypesafeConfigProvider.fromResourcePath())
    )

  def fromHoconString(hocon: String): ZLayer[Any, Config.Error, AppConfig] =
    ZLayer.fromZIO(
      read(appConfigDescriptor from TypesafeConfigProvider.fromHoconString(hocon))
    )

  def fromFile(file: File): ZLayer[Any, Config.Error, AppConfig] =
    ZLayer.fromZIO(
      read(appConfigDescriptor from TypesafeConfigProvider.fromHoconFile(file))
    )

  // ---------------------------------------------------------------------------
  // Convenience accessors
  // ---------------------------------------------------------------------------

  val kafka: URIO[AppConfig, KafkaConfig]            = ZIO.service[AppConfig].map(_.kafka)
  val producer: URIO[AppConfig, KafkaProducerConfig] = ZIO.service[AppConfig].map(_.kafka.producer)
  val consumer: URIO[AppConfig, KafkaConsumerConfig] = ZIO.service[AppConfig].map(_.kafka.consumer)
  val window: URIO[AppConfig, WindowConfig]          = ZIO.service[AppConfig].map(_.window)
  val alignment: URIO[AppConfig, AlignmentConfig]    = ZIO.service[AppConfig].map(_.alignment)
  val checkpoint: URIO[AppConfig, CheckpointConfig]  = ZIO.service[AppConfig].map(_.checkpoint)
  val metrics: URIO[AppConfig, MetricsConfig]        = ZIO.service[AppConfig].map(_.metrics)
  val app: URIO[AppConfig, AppAppConfig]             = ZIO.service[AppConfig].map(_.app)
}
