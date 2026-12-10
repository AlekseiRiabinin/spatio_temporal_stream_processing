package cityrover.model

import cityrover.telemetry.{
  SpatialWindowFeatures,
  EnrichedTelemetryEvent,
  PhysioWindowFeatures
}


/** One enriched record per (athlete, window) firing.
  *
  * Carries both modalities:
  *   - `spatial`  — spatial / motion aggregates (`SpatialWindowPayload`)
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
  * field (`SpatialWindowFeatures`) and one `physio` field
  * (`PhysioWindowFeatures`), both of which are populated directly from
  * the case-class fields.
  */
final case class EnrichedAthleteEvent(
  envelope: FeatureEnvelope,
  spatial: SpatialWindowPayload,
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
      spatial = Some(SpatialWindowFeatures(
        speedAvg        = e.spatial.speedAvg,
        speedStd        = e.spatial.speedStd,
        speedMax        = e.spatial.speedMax,
        speedMin        = e.spatial.speedMin,
        accelerationAvg = e.spatial.accelerationAvg,
        jerkAvg         = e.spatial.jerkAvg,
        turnRateAvg     = e.spatial.turnRateAvg,
        headingChange   = e.spatial.headingChange,
        stopsCount      = e.spatial.stopsCount,
        distance        = e.spatial.distance,
        idleRatio       = e.spatial.idleRatio,
        updatedAt       = e.spatial.updatedAt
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
