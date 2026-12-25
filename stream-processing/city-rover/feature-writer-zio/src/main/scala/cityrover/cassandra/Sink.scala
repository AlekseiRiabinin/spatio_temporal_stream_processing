
package cityrover.cassandra

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.ConsistencyLevel
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel
import com.datastax.oss.driver.api.core.cql.{BoundStatement, PreparedStatement}
import org.slf4j.LoggerFactory
import zio._

import cityrover.telemetry.{
  EnrichedTelemetryEvent,
  SpatialWindowFeatures,
  PhysioWindowFeatures
}
import cityrover.util.{AppConfig, CassandraConfig}


final class CassandraSink(
  session: CqlSession,
  cfg: CassandraConfig
):

  private val log = LoggerFactory.getLogger(getClass)

  import CassandraSink.*

  // ---------------------------------------------------------------------------
  // Prepare the INSERT once at construction.
  //
  // Column binds:       indexes 0..27
  // USING TIMESTAMP ?:  index 28
  // Total binds:        29
  // ---------------------------------------------------------------------------

  private val insertStmt: PreparedStatement =
    session.prepare(cqlInsert(cfg.keyspace, cfg.table))

  /** Consistency level from configuration. */
  private val consistency: ConsistencyLevel =
    DefaultConsistencyLevel.valueOf(cfg.driver.consistency)

  // ---------------------------------------------------------------------------
  // Write one enriched telemetry event.
  // ---------------------------------------------------------------------------

  def write(proto: EnrichedTelemetryEvent): Task[Unit] =
    if proto.athleteId.isEmpty then
      ZIO.fail(
        new IllegalArgumentException(
          "EnrichedTelemetryEvent.athleteId is empty"
        )
      )
    else
      val tsMicros = proto.windowEndTs * 1000L

      val spatial =
        proto.spatial.getOrElse(SpatialWindowFeatures())

      val physio =
        proto.physio.getOrElse(PhysioWindowFeatures())

      val bound: BoundStatement =
        bind(proto, spatial, physio, tsMicros)

      // Debug: verify the primary key before execution.
      log.debug(
        s"Writing athleteId=${proto.athleteId}, " +
        s"windowEndTs=${proto.windowEndTs}, " +
        s"timestampMicros=$tsMicros"
      )

      ZIO
        .fromCompletionStage(
          session.executeAsync(bound).toCompletableFuture
        )
        .unit
        .tapError(e =>
          ZIO.logErrorCause(
            "Cassandra write failed: " +
            s"athleteId=${proto.athleteId}, " +
            s"windowEndTs=${proto.windowEndTs}, " +
            s"consistency=${cfg.driver.consistency}",
            Cause.fail(e)
          )
        )

  // ---------------------------------------------------------------------------
  // Bind all 29 positional parameters.
  //
  // IMPORTANT:
  // BoundStatement is immutable.
  // Every setter returns a NEW BoundStatement.
  // Therefore, every setter result MUST be reassigned to b.
  // ---------------------------------------------------------------------------

  private def bind(
    e: EnrichedTelemetryEvent,
    spatial: SpatialWindowFeatures,
    physio: PhysioWindowFeatures,
    tsMicros: Long
  ): BoundStatement =

    var b: BoundStatement = insertStmt.bind()

    // Primary key
    b = b.setString(0, e.athleteId)
    b = b.setLong(1, e.windowEndTs)

    // Raw spatial snapshot
    b = b.setLong(2, e.ts)
    b = b.setDouble(3, e.lat)
    b = b.setDouble(4, e.lon)
    b = b.setDouble(5, e.speed)
    b = b.setDouble(6, e.heading)

    // Spatial / motion aggregates
    b = b.setDouble(7, spatial.speedAvg)
    b = b.setDouble(8, spatial.speedStd)
    b = b.setDouble(9, spatial.speedMax)
    b = b.setDouble(10, spatial.speedMin)
    b = b.setDouble(11, spatial.accelerationAvg)
    b = b.setDouble(12, spatial.jerkAvg)
    b = b.setDouble(13, spatial.turnRateAvg)
    b = b.setDouble(14, spatial.headingChange)
    b = b.setInt(15, spatial.stopsCount)
    b = b.setDouble(16, spatial.distance)
    b = b.setDouble(17, spatial.idleRatio)

    // Physiological aggregates
    b = b.setDouble(18, physio.heartRateAvg)
    b = b.setDouble(19, physio.hrvRmssd)
    b = b.setDouble(20, physio.ppgSignalQuality)
    b = b.setDouble(21, physio.motionIntensity)
    b = b.setDouble(22, physio.motionArtifactRatio)

    // Metadata / observability
    b = b.setString(23, e.featureVersion)
    b = b.setLong(24, e.featureTimestamp)
    b = b.setLong(25, e.featureLatencyMs)
    b = b.setLong(26, e.processingTimeMs)

    // LWW column: updated_at
    b = b.setLong(27, e.windowEndTs)

    // USING TIMESTAMP ? (index 28)
    b = b.setLong(28, tsMicros)

    // Per-statement consistency
    b = b.setConsistencyLevel(consistency)

    b


// =============================================================================
// Companion object
// =============================================================================

object CassandraSink:

  val layer: ZLayer[AppConfig & CqlSession, Throwable, CassandraSink] =
    ZLayer.fromZIO {
      for
        cfg     <- ZIO.service[AppConfig]
        session <- ZIO.service[CqlSession]
      yield new CassandraSink(session, cfg.cassandra)
    }

  // ---------------------------------------------------------------------------
  // CQL INSERT
  //
  // 28 table columns + 1 USING TIMESTAMP parameter.
  // ---------------------------------------------------------------------------

  private[cassandra] def cqlInsert(
    ks: String,
    tbl: String
  ): String =

    s"""INSERT INTO $ks.$tbl (
       |  athlete_id, window_end_ts,
       |  ts, lat, lon, speed, heading,
       |  speed_avg, speed_std, speed_max, speed_min,
       |  acceleration_avg, jerk_avg, turn_rate_avg, heading_change,
       |  stops_count, distance, idle_ratio,
       |  heart_rate_avg, hrv_rmssd, ppg_signal_quality,
       |  motion_intensity, motion_artifact_ratio,
       |  feature_version, feature_timestamp, feature_latency_ms, processing_time_ms,
       |  updated_at
       |) VALUES (
       |  ?, ?, ?,
       |  ?, ?, ?, ?,
       |  ?, ?, ?, ?,
       |  ?, ?, ?, ?,
       |  ?, ?, ?,
       |  ?, ?, ?,
       |  ?, ?,
       |  ?, ?, ?, ?,
       |  ?
       |) USING TIMESTAMP ?""".stripMargin
