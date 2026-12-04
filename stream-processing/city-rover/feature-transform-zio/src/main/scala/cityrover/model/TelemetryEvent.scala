package cityrover.model


/** Domain representation of one raw spatial telemetry event.
  *
  * The event is produced from a cityrover.telemetry.Telemetry
  * protobuf message consumed from the spatial Kafka topic.
  *
  * Timestamp:
  *   ts is epoch milliseconds (real wall-clock time).
  *   The first spatial event establishes T0 for physiological
  *   stream alignment.
  *
  * Identity:
  *   The legacy protobuf field roverId is mapped to athleteId
  *   at the Kafka consumer boundary.
  *
  * Optional protobuf fields (lat, lon, speed, heading) are
  * defaulted to 0.0 during deserialization.
  *
  * This is a spatial-only domain model. Physiological events
  * are represented independently by PhysioEvent.
  */
final case class TelemetryEvent(
  athleteId: String,
  ts: Long,
  lat: Double,
  lon: Double,
  speed: Double,
  heading: Double
)
