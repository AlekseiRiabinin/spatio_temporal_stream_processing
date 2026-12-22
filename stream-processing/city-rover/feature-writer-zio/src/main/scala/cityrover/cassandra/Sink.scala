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
import cityrover.util.{AppConfig, CassandraConfig, CassandraDriverConfig}


final class CassandraSink(
  session: CqlSession,
  cfg: CassandraConfig
):

  private val log = LoggerFactory.getLogger(getClass)

  // Bring the companion object's members (cqlInsert) into scope.
  import CassandraSink.*

  // ---------------------------------------------------------------------------
  // Prepare the single INSERT once at construction.
  //
  // The `USING TIMESTAMP ?` is the LAST `?` — the positional bind
  // index 28 (the 29th bind). The column binds are 0..27.
  // ---------------------------------------------------------------------------

  private val insertStmt: PreparedStatement =
    session.prepare(cqlInsert(cfg.keyspace, cfg.table))

  /** The consistency level from the config — `LOCAL_ONE` for the
    * single-node dev cluster — `LOCAL_QUORUM` for a multi-node. The
    * `DefaultConsistencyLevel.valueOf` maps the config string
    * ("LOCAL_ONE") to the driver enum (which implements the
    * `ConsistencyLevel` interface).
    */
  private val consistency: ConsistencyLevel =
    DefaultConsistencyLevel.valueOf(cfg.driver.consistency)

  def write(proto: EnrichedTelemetryEvent): Task[Unit] =
    if proto.athleteId.isEmpty then
      ZIO.fail(new IllegalArgumentException("EnrichedTelemetryEvent.athleteId is empty"))
    else
      val tsMicros = proto.windowEndTs * 1000L

      val spatial = proto.spatial.getOrElse(SpatialWindowFeatures())
      val physio  = proto.physio.getOrElse(PhysioWindowFeatures())

      val bound: BoundStatement = bind(proto, spatial, physio, tsMicros)

      ZIO
        .fromCompletionStage(session.executeAsync(bound).toCompletableFuture)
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

  private def bind(
    e: EnrichedTelemetryEvent,
    spatial: SpatialWindowFeatures,
    physio: PhysioWindowFeatures,
    tsMicros: Long
  ): BoundStatement =
    val b = insertStmt.bind()

    // Primary key
    b.setString(0,  e.athleteId)
    b.setLong(1,    e.windowEndTs)

    // Raw spatial snapshot
    b.setLong(2,    e.ts)
    b.setDouble(3,  e.lat)
    b.setDouble(4,  e.lon)
    b.setDouble(5,  e.speed)
    b.setDouble(6,  e.heading)

    // Spatial / motion aggregates
    b.setDouble(7,  spatial.speedAvg)
    b.setDouble(8,  spatial.speedStd)
    b.setDouble(9,  spatial.speedMax)
    b.setDouble(10, spatial.speedMin)
    b.setDouble(11, spatial.accelerationAvg)
    b.setDouble(12, spatial.jerkAvg)
    b.setDouble(13, spatial.turnRateAvg)
    b.setDouble(14, spatial.headingChange)
    b.setInt(15,    spatial.stopsCount)
    b.setDouble(16, spatial.distance)
    b.setDouble(17, spatial.idleRatio)

    // Physiological aggregates
    b.setDouble(18, physio.heartRateAvg)
    b.setDouble(19, physio.hrvRmssd)
    b.setDouble(20, physio.ppgSignalQuality)
    b.setDouble(21, physio.motionIntensity)
    b.setDouble(22, physio.motionArtifactRatio)

    // Metadata / observability
    b.setString(23, e.featureVersion)
    b.setLong(24,   e.featureTimestamp)
    b.setLong(25,   e.featureLatencyMs)
    b.setLong(26,   e.processingTimeMs)

    // LWW column — the windowEndTs
    b.setLong(27,   e.windowEndTs)

    // USING TIMESTAMP ? — the LAST positional bind (index 28)
    b.setLong(28,   tsMicros)

    // Per-statement consistency
    b.setConsistencyLevel(consistency)

    b


object CassandraSink:

  val layer: ZLayer[AppConfig & CqlSession, Throwable, CassandraSink] =
    ZLayer.fromZIO {
      for
        cfg     <- ZIO.service[AppConfig]
        session <- ZIO.service[CqlSession]
      yield new CassandraSink(session, cfg.cassandra)
    }

  private[cassandra] def cqlInsert(ks: String, tbl: String): String =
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
