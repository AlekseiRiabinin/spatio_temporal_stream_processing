package cityrover.alignment

import cityrover.util.AlignmentConfig


/** The shared time base for the two-stream join.
  *
  * The spatial stream (`rover-telemetry-protobuf`) carries real wall-clock
  * epoch-ms timestamps from the rover-simulator. The physiological stream
  * (`physio-telemetry-protobuf`) carries session-relative milliseconds
  * (`time_sec * 1000` from the Wrist PPG dataset).
  *
  * To join them by event time, both must be on the same time base. This
  * class defines that base:
  *
  *   - `t0` is the first spatial event's `ts` — the anchor.
  *   - `sessionOffsets` maps each `athleteId` to its offset from `t0`.
  *     The Wrist PPG dataset has one recording session per athlete
  *     (walking / running / cycling), each starting at `time_sec = 0`.
  *     The offset places the session on the shared timeline:
  *
  *       sessionOffset(athleteId) = sessionIndex * sessionSpacingMs
  *
  *     so sessions don't overlap (unless they're meant to).
  *
  * Physio `ts` alignment:
  *
  *   ts_epoch_ms = t0 + sessionOffset(athleteId) + native_ts
  *
  * where `native_ts = time_sec * 1000` (the raw session-relative value
  * carried in `PhysioTelemetry.ts`).
  *
  * The `TimeBase` is built once, after `t0` is discovered (from the first
  * spatial event) and the session offsets are known (from config). The
  * `PhysioAligner` uses it for every physio event; the `SpatialAligner`
  * doesn't need it (spatial events are already epoch-ms).
  *
  * @param t0               epoch-ms anchor (the first spatial event's ts)
  * @param sessionOffsets   athleteId → offset from t0, in milliseconds
  */
final case class TimeBase(
  t0: Long,
  sessionOffsets: Map[String, Long]
):

  /** Map a physio event's session-relative timestamp to epoch-ms.
    *
    * If the athleteId is not in `sessionOffsets`, the offset defaults to
    * `0L` — the session is assumed to start at `t0`. This is the right
    * default if there's only one session per athlete and the offset map
    * is populated from config; a missing entry means "no explicit offset,
    * anchor at t0." If you want stricter behavior (fail on unknown
    * athleteId), replace `getOrElse(athleteId, 0L)` with
    * `getOrElse(athleteId, throw new IllegalArgumentException(...))`.
    */
  def physioTs(athleteId: String, nativeTs: Long): Long =
    t0 + sessionOffsets.getOrElse(athleteId, 0L) + nativeTs

object TimeBase:

  /** Build a `TimeBase` from the discovered `t0` and the config.
    *
    * The config (`cityrover.alignment.sessionOffsets`) is a map of
    * athleteId → offset in milliseconds. The `AlignmentConfig` case class
    * (in `util/Config.scala`) exposes it as `sessionOffsets:
    * Map[String, Long]`.
    */
  def fromConfig(t0: Long, cfg: AlignmentConfig): TimeBase =
    TimeBase(t0, cfg.sessionOffsets)
