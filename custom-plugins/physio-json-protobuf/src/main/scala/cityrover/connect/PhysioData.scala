package cityrover.connect


/** Domain representation of one physiological sample — the parsed form
  * of the JDBC Source Connector's `athlete_telemetry` JSON.
  *
  * The mirror of `TelemetryData` (the spatial plugin's domain type for
  * the simulator's JSON). `JsonToPhysioTelemetry.parse` produces it;
  * `PhysioTelemetryProtobufEncoder.encode` maps it to the
  * `PhysioTelemetry` proto.
  *
  * The fields are the `Option`-wrapped raw values — a missing or
  * malformed optional JSON field is `None` (lenient parsing, same as
  * `JsonToTelemetry`'s `TelemetryData`). The `athleteId` (from the
  * JSON's `record_id`) and `ts` (from `time_sec * 1000`) are required.
  *
  * `ts` is SESSION-RELATIVE milliseconds — the transform job's
  * `PhysioAligner` maps it to epoch-ms. This type does not carry the
  * aligned value.
  */
final case class PhysioData(
  athleteId: String,
  ts: Long,
  isRPeak: Option[Boolean],
  chestEcg: Option[Double],
  wristPpg: Option[Double],
  lowNoiseAccelX: Option[Double],
  lowNoiseAccelY: Option[Double],
  lowNoiseAccelZ: Option[Double],
  wideRangeAccelX: Option[Double],
  wideRangeAccelY: Option[Double],
  wideRangeAccelZ: Option[Double],
  gyroX: Option[Double],
  gyroY: Option[Double],
  gyroZ: Option[Double]
)
