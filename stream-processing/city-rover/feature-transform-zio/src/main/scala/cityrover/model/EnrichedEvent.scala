package cityrover.model

import cityrover.telemetry.{
  AthleteWindowFeatures,
  EnrichedTelemetryEvent,
  PhysioWindowFeatures
}


/** One enriched record per (athlete, window) firing.
  *
  * Carries both modalities:
  *   - `features` — spatial / motion aggregates (`AthleteWindowPayload`)
  *   - `physio`   — physiological aggregates (`PhysioWindowPayload`)
  *
  * The single `EnrichedAthleteEvent` replaces the previous four-window
  * subtype hierarchy (`EnrichedEvent5s` / `EnrichedEvent30s` /
  * `EnrichedEvent1m` / `EnrichedEvent5m`). The design now uses one
  * configurable window (`cityrover.window.sizeMs`), so there is exactly
  * one enriched record shape, not four.
  *
  * The envelope (`FeatureEnvelope`) carries identity (`athleteId`),
  * the window boundary (`windowEndTs`), the latest spatial snapshot
  * (`ts`, `lat`, `lon`, `speed`, `heading`), and processing metadata.
  * It does NOT carry the routing fields (`edgeId`, `routeId`,
  * `gridCellId`, `regionId`, snapped-* ) that the previous rover
  * pipeline had — they are not part of the athlete-monitoring design.
  *
  * `toProtobuf` is a single fill: no `oneof` dispatch, no subtype
  * match. The proto's `EnrichedTelemetryEvent` has one `features`
  * field (`AthleteWindowFeatures`) and one `physio` field
  * (`PhysioWindowFeatures`), both of which are populated directly from
  * the case-class fields.
  */
final case class EnrichedAthleteEvent(
  envelope: FeatureEnvelope,
  features: AthleteWindowPayload,
  physio: PhysioWindowPayload
)

// ============================================================
// Conversion to protobuf
// ============================================================

extension (e: EnrichedAthleteEvent)
  def toProtobuf: EnrichedTelemetryEvent =
    EnrichedTelemetryEvent(
      windowEndTs = e.envelope.windowEndTs,
      athleteId   = e.envelope.athleteId,

      // Raw spatial snapshot (latest event in the window)
      ts      = e.envelope.ts,
      lat     = e.envelope.lat,
      lon     = e.envelope.lon,
      speed   = e.envelope.speed,
      heading = e.envelope.heading,

      // Spatial / motion aggregates
      features = Some(AthleteWindowFeatures(
        speedAvg        = e.features.speedAvg,
        speedStd        = e.features.speedStd,
        speedMax        = e.features.speedMax,
        speedMin        = e.features.speedMin,
        accelerationAvg = e.features.accelerationAvg,
        jerkAvg         = e.features.jerkAvg,
        turnRateAvg     = e.features.turnRateAvg,
        headingChange   = e.features.headingChange,
        stopsCount      = e.features.stopsCount,
        distance        = e.features.distance,
        idleRatio       = e.features.idleRatio,
        updatedAt       = e.features.updatedAt
      )),

      // Physiological aggregates
      physio = Some(PhysioWindowFeatures(
        heartRateAvg        = e.physio.heartRateAvg,
        hrvRmssd            = e.physio.hrvRmssd,
        ppgSignalQuality    = e.physio.ppgSignalQuality,
        motionIntensity     = e.physio.motionIntensity,
        motionArtifactRatio = e.physio.motionArtifactRatio,
        updatedAt           = e.physio.updatedAt
      )),

      // ML metadata / observability
      featureVersion   = e.envelope.featureVersion,
      featureTimestamp = e.envelope.featureTimestamp,
      featureLatencyMs = e.envelope.featureLatencyMs,
      processingTimeMs = e.envelope.processingTimeMs
    )
