-- Postgres
CREATE TABLE IF NOT EXISTS public.athlete_telemetry (
    id                                       BIGSERIAL PRIMARY KEY,
    record_id                                TEXT             NOT NULL,
    sample_idx                               BIGINT           NOT NULL,
    time_sec                                 DOUBLE PRECISION NOT NULL,
    wallclock_sec                            DOUBLE PRECISION,          -- sample_times_for_all_signals_apart_from_ecg
    is_r_peak                                BOOLEAN          NOT NULL DEFAULT FALSE,
    chest_ecg                                REAL,
    wrist_ppg                                REAL,
    wrist_gyro_x                             REAL,
    wrist_gyro_y                             REAL,
    wrist_gyro_z                             REAL,
    wrist_low_noise_accelerometer_x          REAL,
    wrist_low_noise_accelerometer_y          REAL,
    wrist_low_noise_accelerometer_z          REAL,
    wrist_wide_range_accelerometer_x         REAL,
    wrist_wide_range_accelerometer_y         REAL,
    wrist_wide_range_accelerometer_z         REAL,
    wrist_mag_x                              REAL,
    wrist_mag_y                              REAL,
    wrist_mag_z                              REAL,
    replay_at                                TIMESTAMPTZ                -- replay schedule, set before each clean run
);

-- For a table that was created without replay_at
ALTER TABLE public.athlete_telemetry
    ADD COLUMN IF NOT EXISTS replay_at TIMESTAMPTZ;

-- Used by the JDBC connector (timestamp+incrementing mode)
CREATE INDEX IF NOT EXISTS athlete_replay_idx
    ON public.athlete_telemetry (replay_at, id);


-- Run with auto-commit on, after the data is loaded

UPDATE public.athlete_telemetry
SET replay_at = date_trunc('milliseconds', now() + interval '8 minutes')
                + time_sec * interval '1 second';

VACUUM ANALYZE public.athlete_telemetry;

-- Save this value to .alignment_t0
SELECT round(extract(epoch FROM replay_at - time_sec * interval '1 second') * 1000)::bigint AS t0_ms
FROM public.athlete_telemetry
LIMIT 1;



-- Cassandra
CREATE KEYSPACE IF NOT EXISTS athlete_telemetry
  WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
  };

USE athlete_telemetry;

CREATE TABLE IF NOT EXISTS athlete_features (
  athlete_id               text,
  window_end_ts            bigint,

  -- raw spatial snapshot (latest event in the window)
  ts                       bigint,
  lat                      double,
  lon                      double,
  speed                    double,
  heading                  double,

  -- spatial / motion aggregates  (SpatialWindowFeatures)
  speed_avg                double,
  speed_std                double,
  speed_max                double,
  speed_min                double,
  acceleration_avg         double,
  jerk_avg                 double,
  turn_rate_avg            double,
  heading_change           double,
  stops_count              int,
  distance                 double,
  idle_ratio               double,

  -- physiological aggregates  (PhysioWindowFeatures)
  heart_rate_avg           double,
  hrv_rmssd                double,
  ppg_signal_quality       double,
  motion_intensity         double,
  motion_artifact_ratio    double,

  -- metadata / observability
  feature_version          text,
  feature_timestamp        bigint,
  feature_latency_ms       bigint,
  processing_time_ms       bigint,

  -- LWW timestamp column — the windowEndTs (epoch-ms); the writer
  -- binds USING TIMESTAMP = window_end_ts * 1000 (µs)
  updated_at               bigint,

  PRIMARY KEY (athlete_id, window_end_ts)
)
WITH CLUSTERING ORDER BY (window_end_ts DESC);
