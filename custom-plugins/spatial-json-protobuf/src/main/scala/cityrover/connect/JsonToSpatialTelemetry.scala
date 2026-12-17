package cityrover.connect

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import scala.util.Try


/** Parses the rover-simulator's JSON (one `rover-telemetry-raw` event)
  * into a `SpatialData` domain object.
  *
  * The JSON shape is the simulator's `TelemetryEvent` (from
  * `cityrover.sim.model.TelemetryEvent`):
  *
  * {{{
  * {
  *   "roverId": "rover-1",
  *   "ts": 1700000000000,
  *   "lat": 52.52,
  *   "lon": 13.405,
  *   "speed": 3.2,
  *   "heading": 90.0,
  *   "edgeId": "e-123",
  *   "routeId": "r-456"
  * }
  * }}}
  *
  * The mapping:
  *
  *   - `roverId` → `roverId`, **mapped to a session ID** via
  *     `mapRoverToSession` (rover-N → s<N>_<activity>). The simulator
  *     emits `rover-1..rover-N`; the Wrist PPG physio stream emits
  *     the 19 session IDs (`s1_high_resistance_bike`, `s1_walk`, ...).
  *     The mapping makes the spatial stream's key match the physio
  *     stream's key so the transform job's keyed stream-stream join
  *     fires. The proto field stays named `roverId` (wire compat);
  *     the transform job's `Consumer.scala` renames it to `athleteId`.
  *   - `ts` → `ts` (epoch-ms, passed through — the simulator already
  *     emits wall-clock epoch-ms; the spatial stream is already on the
  *     shared timeline, no alignment needed).
  *   - `lat`, `lon`, `speed`, `heading` → `lat`, `lon`, `speed`,
  *     `heading` (m/s, degrees).
  *   - `edgeId`, `routeId` → `edgeId`, `routeId` (routing concepts;
  *     carried through the proto for compatibility, dropped by the
  *     transform job's domain `SpatialEvent`).
  *
  * **Lenient optional fields:** a missing, null, or wrong-type optional
  * field becomes `None` (not a parse error). This matches
  * `JsonToPhysioTelemetry`'s `optionalDouble` / `optionalString` — a
  * malformed optional field is treated as absent, not as a failure.
  *
  * **Required fields:** `roverId` and `ts` are required — a missing or
  * malformed value returns `Left`. The `SpatialJsonToProtobufTask`
  * throws a `ConnectException` on `Left` (same as the physio task).
  *
  * **The parse errors:** invalid JSON, a non-object JSON, a missing
  * `roverId`, or a missing/non-numeric `ts` returns `Left`. The
  * `Try(...).toEither` wraps the `readTree` (Jackson exception →
  * `Left`); `parseNode` handles the field checks.
  */
object JsonToSpatialTelemetry:

  private val mapper = new ObjectMapper()

  /** The 19 Wrist PPG session IDs (the `record_id` values from
    * `SELECT DISTINCT record_id FROM public.athlete_telemetry`).
    *
    * The rover-simulator emits `rover-1`..`rover-N`; this list is the
    * target key space. The mapping `rover-N → sessionIds((N-1) % 19)`
    * is round-robin: `numRovers = 19` gives a 1:1 mapping, and
    * `numRovers = 50` folds 50 rovers onto the 19 sessions.
    */
  private val sessionIds: Vector[String] = Vector(
    "s1_high_resistance_bike", "s1_low_resistance_bike", "s1_walk",
    "s2_high_resistance_bike", "s2_low_resistance_bike", "s2_walk",
    "s3_high_resistance_bike", "s3_low_resistance_bike", "s3_run", "s3_walk",
    "s4_run",
    "s5_low_resistance_bike", "s5_run",
    "s6_low_resistance_bike", "s6_run", "s6_walk",
    "s8_run", "s8_walk",
    "s9_walk"
  )

  /** Map `rover-N` → one of the 19 session IDs (round-robin / modulo).
    *
    *   rover-1  → sessionIds(0) = s1_high_resistance_bike
    *   rover-2  → sessionIds(1) = s1_low_resistance_bike
    *   ...
    *   rover-19 → sessionIds(18) = s9_walk
    *   rover-20 → sessionIds(0)  = s1_high_resistance_bike   (wraps)
    *
    * A `roverId` that does not match the `rover-N` pattern (e.g. an
    * already-mapped session ID passed through a second time, or a
    * malformed value) is returned unchanged — the parser does not
    * throw; the mapping is idempotent on session IDs.
    */
  private def mapRoverToSession(roverId: String): String =
    val n = Try(roverId.stripPrefix("rover-").toInt).toOption

    n match
      case Some(i) if i >= 1 =>
        sessionIds(Math.floorMod(i - 1, sessionIds.length))
      case _ =>
        // Not a "rover-N" value — pass through unchanged (e.g. it is
        // already a session ID, or the simulator was reconfigured to
        // emit session IDs directly).
        roverId

  /** Parse one JSON record into a `SpatialData`.
    *
    * Returns `Right(data)` on success, `Left(errorMessage)` on a
    * malformed record (missing `roverId`, non-numeric `ts`, invalid
    * JSON, etc.).
    */
  def parse(json: String): Either[String, SpatialData] =
    Try(mapper.readTree(json)).toEither.left
      .map(error => s"Invalid JSON: ${error.getMessage}")
      .flatMap(parseNode)

  private def parseNode(
    node: JsonNode
  ): Either[String, SpatialData] =

    if node == null || !node.isObject then
      return Left("SpatialTelemetry JSON must be a JSON object")

    for
      roverId <- requiredString(node, "roverId")
      ts      <- requiredLong(node, "ts")
    yield
      SpatialData(
        roverId = mapRoverToSession(roverId),   // ← the one functional change
        ts      = ts,
        lat     = optionalDouble(node, "lat"),
        lon     = optionalDouble(node, "lon"),
        speed   = optionalDouble(node, "speed"),
        heading = optionalDouble(node, "heading"),
        edgeId  = optionalString(node, "edgeId"),
        routeId = optionalString(node, "routeId")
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

  /** Read a required integer field. Returns `Left` if missing, null, or
    * not an integer. The simulator's `ts` is a `Long` (epoch-ms), so
    * this reads `isIntegralNumber` / `asLong` rather than a double. */
  private def requiredLong(
    node: JsonNode,
    field: String
  ): Either[String, Long] =
    val value = node.get(field)

    if value == null || value.isNull then
      Left(s"Missing required field: $field")
    else if value.isIntegralNumber then
      Right(value.asLong())
    else if value.isTextual then
      // The simulator serializes `ts: Long` as a JSON number, but be
      // lenient: a quoted integer is still parseable.
      Try(value.asText().toLong).toEither.left
        .map(_ => s"Field '$field' must be an integer")
    else
      Left(s"Field '$field' must be an integer")

  /** Read an optional double field. Returns `None` if missing, null, or
    * not a number (lenient — matches `JsonToPhysioTelemetry.optionalDouble`). */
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

  /** Read an optional string field. Returns `None` if missing, null, or
    * not a string. */
  private def optionalString(
    node: JsonNode,
    field: String
  ): Option[String] =
    val value = node.get(field)

    if value == null || value.isNull then
      None
    else if value.isTextual then
      Some(value.asText())
    else
      None
