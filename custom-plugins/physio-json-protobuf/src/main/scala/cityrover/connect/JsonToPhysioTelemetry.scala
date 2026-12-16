package cityrover.connect

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import scala.util.Try


/** Parses the JDBC Source Connector's JSON (one `athlete_telemetry`
  * row) into a `PhysioData` domain object.
  *
  * The JSON shape is the flat row from the JDBC connector — the
  * `athlete_telemetry` table's columns:
  *
  * {{{
  * {
  *   "id": 123,
  *   "record_id": "s1_walk",
  *   "sample_idx": 456,
  *   "time_sec": 3.5,
  *   "wallclock_sec": 1700000000.0,
  *   "is_r_peak": false,
  *   "chest_ecg": 0.5,
  *   "wrist_ppg": 0.3,
  *   "wrist_gyro_x": 0.01, "wrist_gyro_y": 0.02, "wrist_gyro_z": 0.03,
  *   "wrist_low_noise_accelerometer_x": 0.1,
  *   "wrist_low_noise_accelerometer_y": 0.2,
  *   "wrist_low_noise_accelerometer_z": 0.3,
  *   "wrist_wide_range_accelerometer_x": 0.4,
  *   "wrist_wide_range_accelerometer_y": 0.5,
  *   "wrist_wide_range_accelerometer_z": 0.6,
  *   "wrist_mag_x": 0.7, "wrist_mag_y": 0.8, "wrist_mag_z": 0.9
  * }
  * }}}
  *
  * The mapping:
  *
  *   - `record_id` → `athleteId` (the session identifier, used as the
  *     `athleteId` for the join — the same rename the spatial
  *     `JsonToTelemetry` does for `roverId` → `athleteId`).
  *   - `time_sec` → `ts` = `(time_sec * 1000).toLong` (the JDBC column
  *     is in seconds; the proto's `ts` is SESSION-RELATIVE milliseconds.
  *     The transform job's `PhysioAligner` aligns it to epoch-ms — this
  *     parser does NOT align, it only converts seconds → ms).
  *   - `is_r_peak` → `isRPeak` (boolean).
  *   - `chest_ecg` → `chestEcg` (mV).
  *   - `wrist_ppg` → `wristPpg` (raw PPG).
  *   - `wrist_low_noise_accelerometer_x/y/z` → `lowNoiseAccelX/Y/Z`.
  *   - `wrist_wide_range_accelerometer_x/y/z` → `wideRangeAccelX/Y/Z`.
  *   - `wrist_gyro_x/y/z` → `gyroX/Y/Z`.
  *
  * **Ignored columns:** `id` (the JDBC connector's incrementing
  * cursor — the source offset, not carried in the proto), `sample_idx`
  * (redundant with `time_sec`), `wallclock_sec` (the dataset's
  * wall-clock; the `time_sec` is the event-time used for windowing),
  * `wrist_mag_x/y/z` (magnetometer — not in the proto).
  *
  * **Lenient optional fields:** a missing, null, or wrong-type optional
  * field becomes `None` (not a parse error). This matches the
  * `JsonToTelemetry`'s `optionalDouble` / `optionalString` — a
  * malformed optional field is treated as absent, not as a failure.
  * The transform job's `Consumer.streamPhysio` reads the `Option`s
  * with `.getOrElse(0.0)`.
  *
  * **Required fields:** `record_id` and `time_sec` are required — a
  * missing or malformed value returns `Left`. The `PhysioJsonToProtobufTask`
  * skips the record (logs a warning) on `Left`.
  *
  * **The parse errors:** invalid JSON, a non-object JSON, a missing
  * `record_id`, or a missing/non-numeric `time_sec` returns `Left`.
  * The `Try(...).toEither` wraps the `readTree` (the Jackson
  * exception → `Left`); the `parseNode` handles the field checks.
  */
object JsonToPhysioTelemetry:

  private val mapper = new ObjectMapper()

  /** Parse one JSON record into a `PhysioData`.
    *
    * Returns `Right(physioData)` on success, `Left(errorMessage)` on a
    * malformed record (missing `record_id`, non-numeric `time_sec`,
    * invalid JSON, etc.).
    */
  def parse(json: String): Either[String, PhysioData] =
    Try(mapper.readTree(json)).toEither.left
      .map(error => s"Invalid JSON: ${error.getMessage}")
      .flatMap(parseNode)

  private def parseNode(
    node: JsonNode
  ): Either[String, PhysioData] =

    if node == null || !node.isObject then
      return Left("PhysioTelemetry JSON must be a JSON object")

    for
      athleteId <- requiredString(node, "record_id")
      timeSec   <- requiredDouble(node, "time_sec")
    yield
      PhysioData(
        athleteId       = athleteId,
        ts              = (timeSec * 1000.0).toLong,
        isRPeak         = optionalBoolean(node, "is_r_peak"),
        chestEcg        = optionalDouble(node, "chest_ecg"),
        wristPpg        = optionalDouble(node, "wrist_ppg"),
        lowNoiseAccelX  = optionalDouble(node, "wrist_low_noise_accelerometer_x"),
        lowNoiseAccelY  = optionalDouble(node, "wrist_low_noise_accelerometer_y"),
        lowNoiseAccelZ  = optionalDouble(node, "wrist_low_noise_accelerometer_z"),
        wideRangeAccelX = optionalDouble(node, "wrist_wide_range_accelerometer_x"),
        wideRangeAccelY = optionalDouble(node, "wrist_wide_range_accelerometer_y"),
        wideRangeAccelZ = optionalDouble(node, "wrist_wide_range_accelerometer_z"),
        gyroX           = optionalDouble(node, "wrist_gyro_x"),
        gyroY           = optionalDouble(node, "wrist_gyro_y"),
        gyroZ           = optionalDouble(node, "wrist_gyro_z")
      )

  // ============================================================
  // JSON field accessors
  // ============================================================

  /** Read a required string field. Returns `Left` if missing, null, or
    * not a string. */
  private def requiredString(
    node: JsonNode,
    field: String
  ): Either[String, String] =
    val value = node.get(field)

    if value == null || value.isNull then
      Left(s"Missing required field: $field")
    else if !value.isTextual then
      Left(s"Field '$field' must be a string")
    else
      Right(value.asText())

  /** Read a required numeric field. Returns `Left` if missing, null, or
    * not a number. */
  private def requiredDouble(
    node: JsonNode,
    field: String
  ): Either[String, Double] =
    val value = node.get(field)

    if value == null || value.isNull then
      Left(s"Missing required field: $field")
    else if value.isNumber then
      Right(value.asDouble())
    else if value.isTextual then
      // The JDBC connector's JSON may quote numeric values (Postgres
      // NUMERIC/DOUBLE columns can be serialized as strings). Try to
      // parse the string.
      Try(value.asText().toDouble).toEither.left
        .map(_ => s"Field '$field' must be a number")
    else
      Left(s"Field '$field' must be a number")

  /** Read an optional double field. Returns `None` if missing, null, or
    * not a number (lenient — matches `JsonToTelemetry.optionalDouble`). */
  private def optionalDouble(
    node: JsonNode,
    field: String
  ): Option[Double] =
    val value = node.get(field)

    if value == null || value.isNull then
      None
    else if value.isNumber then
      Some(value.asDouble())
    else if value.isTextual then
      Try(value.asText().toDouble).toOption
    else
      None

  /** Read an optional boolean field. Returns `None` if missing, null, or
    * not a boolean (lenient — matches `JsonToTelemetry.optionalDouble`). */
  private def optionalBoolean(
    node: JsonNode,
    field: String
  ): Option[Boolean] =
    val value = node.get(field)

    if value == null || value.isNull then
      None
    else if value.isBoolean then
      Some(value.asBoolean())
    else if value.isTextual then
      value.asText().toLowerCase match
        case "true"  => Some(true)
        case "false" => Some(false)
        case _       => None
    else
      None
