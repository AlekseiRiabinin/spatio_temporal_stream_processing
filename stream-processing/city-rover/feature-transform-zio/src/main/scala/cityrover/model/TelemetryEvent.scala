package cityrover.model

/** Domain representation of one raw spatial telemetry event.
  *
  * Produced by parsing a `cityrover.telemetry.Telemetry` protobuf message
  * from the spatial stream topic (e.g. `rover-telemetry-protobuf`, fed by
  * the rover-simulator via Kafka Connect).
  *
  * `ts` is epoch-ms (real wall clock from the simulator). The first
  * spatial event's `ts` establishes `T0`, the anchor for the physio
  * stream's time alignment (see `alignment.TimeBase` and
  * `alignment.SpatialAligner`).
  *
  * `lat`, `lon`, `speed`, `heading` are optional in the proto
  * (`optional double`) and are defaulted to `0.0` on parse — matching
  * the proto's `getOrElse(0.0)` convention.
  *
  * This is a spatial-only domain type. The physiological stream has its
  * own domain type (`PhysioEvent`), parsed from `PhysioTelemetry`. The
  * two are joined in the window state machine by `athleteId` +
  * `windowEndTs`.
  */
val proto = Telemetry.parseFrom(record.record.value())
val event = TelemetryEvent(
  athleteId = proto.roverId,     // ← rename at the boundary
  lat       = proto.lat.getOrElse(0.0),
  lon       = proto.lon.getOrElse(0.0),
  ts        = proto.ts,
  speed     = proto.speed.getOrElse(0.0),
  heading   = proto.heading.getOrElse(0.0)
)
