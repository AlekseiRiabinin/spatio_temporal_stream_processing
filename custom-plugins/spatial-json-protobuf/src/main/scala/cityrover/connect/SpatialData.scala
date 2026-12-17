package cityrover.connect


/** Domain representation of one raw spatial telemetry event — the parsed
  * form of the rover-simulator's JSON (`rover-telemetry-raw`).
  *
  * The mirror of `PhysioData` (the physio plugin's domain type for the
  * JDBC Source Connector's `athlete_telemetry` JSON). `JsonToSpatialTelemetry.parse`
  * produces it; `SpatialTelemetryProtobufEncoder.encode` maps it to the
  * `SpatialTelemetry` proto.
  *
  * The fields are the `Option`-wrapped raw values — a missing or
  * malformed optional JSON field is `None` (lenient parsing, same as
  * `JsonToPhysioTelemetry`'s `PhysioData`). The `roverId` and `ts` are
  * required.
  *
  * **`roverId` carries a Wrist PPG session ID, not the simulator's
  * `rover-N`.** `JsonToSpatialTelemetry` applies the
  * `rover-N → sessionIds((N-1) % 19)` mapping, so by the time the
  * domain object is built, `roverId` is one of the 19 session IDs
  * (`s1_high_resistance_bike`, `s1_walk`, ...). This matches the
  * physio stream's `athleteId` (the `record_id`), so the transform
  * job's keyed stream-stream join fires. The protobuf field is still
  * named `roverId` (wire compatibility with the shared `telemetry.proto`);
  * the transform job's `Consumer.scala` renames `roverId → athleteId`.
  *
  * **`ts` is epoch-ms** (the simulator's real wall-clock time). It is
  * NOT session-relative — the spatial stream is already on the shared
  * epoch-ms timeline. This is the opposite of `PhysioData.ts`, which
  * is session-relative and gets aligned by `PhysioAligner`.
  *
  * `edgeId` and `routeId` are carried through from the simulator's
  * JSON, but the transform job's domain `SpatialEvent` drops them
  * (they're routing concepts, not athlete monitoring). They stay in
  * `SpatialData` and the proto because removing them would require
  * changing the simulator's `TelemetryEvent`, which is out of scope.
  */
final case class SpatialData(
  roverId: String,        // carries a session ID after the rover-N mapping
  ts: Long,               // epoch-ms (real wall clock)
  lat: Option[Double],
  lon: Option[Double],
  speed: Option[Double],
  heading: Option[Double],
  edgeId: Option[String],
  routeId: Option[String]
)
