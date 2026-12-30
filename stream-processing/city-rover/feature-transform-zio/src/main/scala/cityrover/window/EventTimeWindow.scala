package cityrover.window

import zio.Chunk
import scala.collection.mutable.ArrayBuffer

import cityrover.model.{
  EnrichedAthleteEvent,
  FeatureEnvelope,
  PhysioEvent,
  SpatialEvent
}
import cityrover.util.WindowConfig


/** Two-stream event-time window state machine.
  *
  * Joins spatial and physio events by `(athleteId, windowEnd)` over a
  * tumbling event-time window and produces one `EnrichedAthleteEvent`
  * per complete window.
  *
  * `stepSpatial`, `stepPhysio` and `tickIdle` take the current
  * `WindowState` and return the new state plus any windows that fired.
  *
  * **Window boundary.** `[windowEnd - sizeMs, windowEnd)`, aligned to the
  * Unix epoch.
  *
  * **Firing rule.** When the join watermark
  * `min(spatialWm(athleteId), physioWm(athleteId))` reaches `windowEnd`:
  *   - both accumulators present: the window fires,
  *   - only one present: the half window is discarded.
  *
  * Until then, each side waits in its own accumulator map.
  */
object EventTimeWindow:

  // ============================================================
  // Step functions
  // ============================================================

  /** Consume one spatial event: update its accumulator and watermark,
    * then fire any windows that are ready.
    */
  def stepSpatial(
    state: WindowState,
    event: SpatialEvent,
    config: WindowConfig,
    nowWallClockMs: Long,
    envelopeFor: (SpatialEvent, Long) => FeatureEnvelope
  ): (WindowState, Chunk[EnrichedAthleteEvent]) =
    val athleteId = event.athleteId
    val key = (athleteId, windowEndFor(event.ts, config))

    val spatialWmAfter =
      WatermarkTracker.advance(
        state.spatialWatermarks,
        athleteId,
        event.ts,
        config.allowedLatenessMs,
        nowWallClockMs
      )

    val accBefore = state.spatialAccs.getOrElse(key, SpatialAccumulator.empty)
    val accAfter  = WindowAggregator.addSpatial(accBefore, event)

    val (remainingSpatial, remainingPhysio, fired) =
      fireWhenReady(
        spatialAccs = state.spatialAccs.updated(key, accAfter),
        physioAccs  = state.physioAccs,
        spatialWm   = spatialWmAfter,
        physioWm    = state.physioWatermarks,
        athleteId   = athleteId,
        envelopeFor = envelopeFor
      )

    (
      state.copy(
        spatialAccs       = remainingSpatial,
        physioAccs        = remainingPhysio,
        spatialWatermarks = spatialWmAfter
      ),
      Chunk.fromIterable(fired)
    )

  /** Consume one physio event: update its accumulator and watermark,
    * then fire any windows that are ready.
    *
    * `event.ts` must already be aligned to epoch-ms by `PhysioAligner`.
    */
  def stepPhysio(
    state: WindowState,
    event: PhysioEvent,
    config: WindowConfig,
    nowWallClockMs: Long,
    envelopeFor: (SpatialEvent, Long) => FeatureEnvelope
  ): (WindowState, Chunk[EnrichedAthleteEvent]) =
    val athleteId = event.athleteId
    val key = (athleteId, windowEndFor(event.ts, config))

    val physioWmAfter =
      WatermarkTracker.advance(
        state.physioWatermarks,
        athleteId,
        event.ts,
        config.allowedLatenessMs,
        nowWallClockMs
      )

    val accBefore = state.physioAccs.getOrElse(key, PhysioAccumulator.empty)
    val accAfter  = WindowAggregator.addPhysio(accBefore, event)

    val (remainingSpatial, remainingPhysio, fired) =
      fireWhenReady(
        spatialAccs = state.spatialAccs,
        physioAccs  = state.physioAccs.updated(key, accAfter),
        spatialWm   = state.spatialWatermarks,
        physioWm    = physioWmAfter,
        athleteId   = athleteId,
        envelopeFor = envelopeFor
      )

    (
      state.copy(
        spatialAccs      = remainingSpatial,
        physioAccs       = remainingPhysio,
        physioWatermarks = physioWmAfter
      ),
      Chunk.fromIterable(fired)
    )

  // ============================================================
  // Idleness handling
  // ============================================================

  /** Advance the watermarks of silent streams so that pending windows can
    * fire or be discarded. Called on each tick merged into the pipeline.
    */
  def tickIdle(
    state: WindowState,
    config: WindowConfig,
    nowWallClockMs: Long,
    envelopeFor: (SpatialEvent, Long) => FeatureEnvelope
  ): (WindowState, Chunk[EnrichedAthleteEvent]) =
    val athletes: Set[String] =
      state.spatialWatermarks.lastEventTs.keySet ++
        state.physioWatermarks.lastEventTs.keySet

    var current = state
    val fired = ArrayBuffer.empty[EnrichedAthleteEvent]

    athletes.foreach { athleteId =>
      val spatialWmAfter =
        WatermarkTracker.advanceForIdleness(
          current.spatialWatermarks,
          athleteId,
          config.allowedLatenessMs,
          config.idlenessMs,
          nowWallClockMs
        )
      val physioWmAfter =
        WatermarkTracker.advanceForIdleness(
          current.physioWatermarks,
          athleteId,
          config.allowedLatenessMs,
          config.idlenessMs,
          nowWallClockMs
        )

      val (remainingSpatial, remainingPhysio, ready) =
        fireWhenReady(
          spatialAccs = current.spatialAccs,
          physioAccs  = current.physioAccs,
          spatialWm   = spatialWmAfter,
          physioWm    = physioWmAfter,
          athleteId   = athleteId,
          envelopeFor = envelopeFor
        )

      current = current.copy(
        spatialAccs       = remainingSpatial,
        physioAccs        = remainingPhysio,
        spatialWatermarks = spatialWmAfter,
        physioWatermarks  = physioWmAfter
      )
      fired ++= ready
    }

    (current, Chunk.fromIterable(fired))

  // ============================================================
  // Internals
  // ============================================================

  /** The exclusive end of the epoch-aligned window containing `eventTs`. */
  private def windowEndFor(eventTs: Long, config: WindowConfig): Long =
    val size = config.sizeMs

    Math.multiplyExact(
      Math.floorDiv(eventTs, size) + 1L,
      size
    )

  /** Fire or discard every window of `athleteId` that both streams have
    * passed, oldest first.
    */
  private def fireWhenReady(
    spatialAccs: Map[(String, Long), SpatialAccumulator],
    physioAccs: Map[(String, Long), PhysioAccumulator],
    spatialWm: WatermarkState,
    physioWm: WatermarkState,
    athleteId: String,
    envelopeFor: (SpatialEvent, Long) => FeatureEnvelope
  ): (
    Map[(String, Long), SpatialAccumulator],
    Map[(String, Long), PhysioAccumulator],
    Vector[EnrichedAthleteEvent]
  ) =
    var remainingSpatial = spatialAccs
    var remainingPhysio  = physioAccs
    val fired = Vector.newBuilder[EnrichedAthleteEvent]

    val joinWm: Option[Long] =
      for
        sWm <- spatialWm.watermarkFor(athleteId)
        pWm <- physioWm.watermarkFor(athleteId)
      yield math.min(sWm, pWm)

    joinWm.foreach { jwm =>
      val ripe = (spatialAccs.keysIterator ++ physioAccs.keysIterator)
        .filter(key => key._1 == athleteId && key._2 <= jwm)
        .toSet
        .toVector
        .sortBy(_._2)

      ripe.foreach { key =>
        val windowEnd = key._2

        (spatialAccs.get(key), physioAccs.get(key)) match
        case (Some(sAcc), Some(pAcc)) =>
          sAcc.lastEvent.foreach { lastEvent =>
            fired += EnrichedAthleteEvent(
              envelope = envelopeFor(lastEvent, windowEnd),
              spatial  = WindowAggregator.resultSpatial(sAcc, windowEnd),
              physio   = WindowAggregator.resultPhysio(pAcc, windowEnd)
            )
          }
        case _ =>
          () // Half-window: discard without aggregating

        remainingSpatial = remainingSpatial - key
        remainingPhysio  = remainingPhysio - key
      }
    }

    (remainingSpatial, remainingPhysio, fired.result())
