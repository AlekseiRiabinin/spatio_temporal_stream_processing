package cityrover.model


/** Domain representation of one raw spatial telemetry event.
  *
  * The event is produced from a cityrover.telemetry.SpatialTelemetry
  * protobuf message consumed from the spatial Kafka topic
  * (`rover-telemetry-protobuf`).
  *
  * Timestamp:
  *   ts is epoch milliseconds (real wall-clock time).
  *   The first spatial event establishes T0 for physiological
  *   stream alignment.
  *
  * Identity:
  *   The legacy protobuf field roverId is mapped to athleteId
  *   at the Kafka consumer boundary. The spatial-json-protobuf
  *   Connect plugin maps the simulator's rover-N to one of the
  *   19 Wrist PPG session IDs (s1_high_resistance_bike, s1_walk,
  *   ...) before producing the protobuf, so the wire's roverId
  *   already carries a session ID — matching the physio stream's
  *   athleteId (the record_id). The transform job's keyed
  *   stream-stream join therefore sees the same athleteId on
  *   both sides.
  *
  * Optional protobuf fields (lat, lon, speed, heading) are
  * defaulted to 0.0 during deserialization.
  *
  * This is a spatial-only domain model. Physiological events
  * are represented independently by PhysioEvent.
  */
final case class SpatialEvent(
  athleteId: String,
  ts: Long,
  lat: Double,
  lon: Double,
  speed: Double,
  heading: Double
)
