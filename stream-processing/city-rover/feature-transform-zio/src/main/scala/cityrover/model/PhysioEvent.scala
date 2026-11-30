package cityrover.model


/** Domain representation of one raw physiological sample.
  *
  * Produced by parsing a `cityrover.telemetry.PhysioTelemetry` protobuf
  * message from the physiological stream topic (e.g.
  * `physio-telemetry-protobuf`, fed by the Wrist PPG ingestion pipeline).
  *
  * `ts` is SESSION-RELATIVE milliseconds (`time_sec * 1000` from the
  * source dataset). It is NOT epoch-ms — the transform job's
  * `PhysioAligner` maps it to epoch-ms using the spatial stream's `T0`
  * plus a per-athlete session offset:
  *
  *   ts_epoch_ms = T0 + sessionOffset(athleteId) + ts
  *
  * The domain type carries the raw session-relative value; the alignment
  * happens in the `alignment/` package, upstream of the window state
  * machine. This keeps the window machine unaware of the two time bases
  * — it always sees epoch-ms events after alignment.
  *
  * All `Option[Double]` fields are defaulted to `0.0` on parse, matching
  * the proto's `getOrElse(0.0)` convention. The `isRPeak` `Option[Boolean]`
  * defaults to `false`. A missing sample (e.g. a dropped PPG reading) is
  * indistinguishable from `0.0` in the domain type — if the paper needs
  * to distinguish "no sample" from "sample is zero," this type would need
  * to keep the `Option`s. For the checkpointing experiment, `0.0` is a
  * fine default (the aggregate formulas treat it as a zero reading, which
  * is correct for a missing sample).
  *
  * The transform job holds these raw samples in a `PhysioAccumulator`
  * (one per `(athleteId, windowEnd)`). At 256 Hz × 5 s, that's ~1280
  * samples per window per athlete — the largest component of the
  * checkpoint state.
  */
final case class PhysioEvent(
  athleteId: String,
  ts: Long,
  isRPeak: Boolean,
  chestEcg: Double,
  wristPpg: Double,
  lowNoiseAccelX: Double,
  lowNoiseAccelY: Double,
  lowNoiseAccelZ: Double,
  wideRangeAccelX: Double,
  wideRangeAccelY: Double,
  wideRangeAccelZ: Double,
  gyroX: Double,
  gyroY: Double,
  gyroZ: Double
)
