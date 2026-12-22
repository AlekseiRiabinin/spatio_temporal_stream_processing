package cityrover.cassandra

import com.datastax.oss.driver.api.core.CqlSession
import zio._
import org.slf4j.LoggerFactory


/** Creates the keyspace and the `athlete_features` table on startup.
  *
  * Called once per job with the bootstrap session (no keyspace bound).
  * Uses `CREATE ... IF NOT EXISTS` so it's idempotent across restarts.
  *
  * **Single-window schema — one row per (athlete_id, window_end_ts).**
  *
  *   - `athlete_id` is the **session ID** (`s1_walk`,
  *     `s2_high_resistance_bike`, …) — the partition key.
  *   - `window_end_ts` is the event-time window boundary (epoch-ms) —
  *     the clustering key, `CLUSTERING ORDER BY (window_end_ts DESC)`
  *     (the latest window first).
  *   - One row per `(athlete_id, window_end_ts)` — the `EnrichedTelemetryEvent`
  *     produced by `feature-transform-zio` for each window firing.
  *   - The raw spatial snapshot (`ts`, `lat`, `lon`, `speed`, `heading`) +
  *     the `SpatialWindowFeatures` (12 fields) + the `PhysioWindowFeatures`
  *     (5 fields — the `updatedAt` mirrors the `windowEndTs`, not a separate
  *     column) + the metadata (`feature_version`, `feature_timestamp`,
  *     `feature_latency_ms`, `processing_time_ms`) + the `updated_at`
  *     (the `windowEndTs` — the LWW column).
  *   - The writer uses `USING TIMESTAMP = window_end_ts * 1000` (µs) so
  *     the at-least-once replay is idempotent (the LWW converges to the
  *     same row — same key, same timestamp, same value → a no-op).
  *
  * **The keyspace** is `athlete_telemetry` (the `application.conf`'s
  * `cassandra.keyspace` — the compose `CASSANDRA_KEYSPACE`). The table
  * is `athlete_features` (the `cassandra.table` — the compose
  * `CASSANDRA_TABLE`).
  *
  * **Compaction:** `SizeTieredCompactionStrategy` (the default — the
  * table isn't a time-series — the `window_end_ts` is a clustering key,
  * not a partition key — the `TimeWindowCompactionStrategy` would need
  * the time column in the **partition** key). For the dev single-node,
  * the default is fine.
  */
object CassandraSchema:

  private val log = LoggerFactory.getLogger(getClass)

  /** Create the keyspace and the `athlete_features` table. Idempotent.
    *
    * @param session   bootstrap session (no keyspace bound)
    * @param keyspace  target keyspace name (`athlete_telemetry`)
    * @param table     target table name (`athlete_features`)
    */
  def initialize(session: CqlSession, keyspace: String, table: String): Unit =
    log.info(s"Initializing Cassandra schema (keyspace: $keyspace, table: $table)...")

    // -------------------------------------------------------------------------
    // Keyspace
    // -------------------------------------------------------------------------
    val keyspaceCql =
      s"""
         |CREATE KEYSPACE IF NOT EXISTS $keyspace
         |WITH replication = {
         |  'class': 'SimpleStrategy',
         |  'replication_factor': 1
         |};
         |""".stripMargin

    session.execute(keyspaceCql)
    log.info(s"Keyspace '$keyspace' ensured.")

    // -------------------------------------------------------------------------
    // Table — one row per (athlete_id, window_end_ts).
    //
    // `athlete_id` is the session ID (`s1_walk`, `s2_high_resistance_bike`,
    // …) — the partition key. `window_end_ts` is the event-time window
    // boundary (epoch-ms) — the clustering key (DESC — latest window first).
    //
    // `updated_at` is the `windowEndTs` — the LWW column — the writer binds
    // `USING TIMESTAMP = window_end_ts * 1000` (µs).
    //
    // The `spatial.updatedAt` / `physio.updatedAt` from the proto mirror
    // `windowEndTs` — they are NOT separate columns (the `updated_at`
    // column is the timestamp for both modalities).
    // -------------------------------------------------------------------------
    val tableCql =
      s"""
         |CREATE TABLE IF NOT EXISTS $keyspace.$table (
         |    athlete_id              text,
         |    window_end_ts           bigint,
         |
         |    -- raw spatial snapshot (latest event in the window)
         |    ts                      bigint,
         |    lat                     double,
         |    lon                     double,
         |    speed                   double,
         |    heading                 double,
         |
         |    -- spatial / motion aggregates (SpatialWindowFeatures)
         |    speed_avg               double,
         |    speed_std               double,
         |    speed_max               double,
         |    speed_min               double,
         |    acceleration_avg        double,
         |    jerk_avg                double,
         |    turn_rate_avg           double,
         |    heading_change          double,
         |    stops_count             int,
         |    distance                double,
         |    idle_ratio              double,
         |
         |    -- physiological aggregates (PhysioWindowFeatures)
         |    heart_rate_avg          double,
         |    hrv_rmssd               double,
         |    ppg_signal_quality      double,
         |    motion_intensity        double,
         |    motion_artifact_ratio   double,
         |
         |    -- metadata / observability
         |    feature_version         text,
         |    feature_timestamp       bigint,
         |    feature_latency_ms      bigint,
         |    processing_time_ms      bigint,
         |
         |    -- LWW timestamp (windowEndTs)
         |    updated_at              bigint,
         |
         |    PRIMARY KEY (athlete_id, window_end_ts)
         |) WITH CLUSTERING ORDER BY (window_end_ts DESC)
         |  AND compaction = {
         |      'class': 'SizeTieredCompactionStrategy'
         |  }
         |  AND default_time_to_live = 0;
         |""".stripMargin

    session.execute(tableCql)
    log.info(s"Table '$keyspace.$table' ensured.")

    log.info("Cassandra schema initialization complete.")
