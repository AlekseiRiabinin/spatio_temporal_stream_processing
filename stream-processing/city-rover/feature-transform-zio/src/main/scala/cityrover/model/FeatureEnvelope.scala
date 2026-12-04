package cityrover.model


/** Fields common to every enriched athlete window firing.
  *
  * A single EnrichedAthleteEvent is produced for each completed
  * event-time window. It combines:
  *
  *   - Spatial aggregates (AthleteWindowPayload)
  *   - Physiological aggregates (PhysioWindowPayload)
  *
  * Both modalities share this envelope, which provides athlete
  * identity, window boundaries, the latest spatial snapshot,
  * and processing metadata.
  *
  * Timestamp semantics:
  *
  *   windowEndTs:
  *     Event-time window boundary in epoch milliseconds.
  *     It is deterministic and replay-stable.
  *
  *   ts:
  *     Timestamp of the latest spatial event in the window
  *     (epoch milliseconds).
  *
  *   featureTimestamp:
  *     Mirrors windowEndTs and represents feature freshness.
  *
  *   processingTimeMs:
  *     Processing duration in milliseconds.
  *     This is observability metadata and may differ between
  *     executions and replays.
  *
  * The envelope deliberately excludes physiological samples
  * and aggregates. Those belong to PhysioWindowPayload.
  */
final case class FeatureEnvelope(

  // Identity
  athleteId: String,

  // Latest spatial telemetry snapshot
  ts: Long,
  lat: Double,
  lon: Double,
  speed: Double,
  heading: Double,

  // Event-time window metadata
  windowEndTs: Long,

  // Feature metadata
  featureVersion: String,
  featureTimestamp: Long,
  featureLatencyMs: Long,

  // Processing observability
  processingTimeMs: Long
)
