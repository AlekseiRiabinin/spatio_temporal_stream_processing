package cityrover.window

import zio.Chunk
import scala.collection.mutable.ArrayBuffer

import cityrover.model.{
  SpatialWindowPayload,
  EnrichedAthleteEvent,
  FeatureEnvelope,
  PhysioEvent,
  PhysioWindowPayload,
  SpatialEvent
}
import cityrover.util.WindowConfig


/** Two-stream event-time window state machine.
  *
  * Consumes events from two streams (spatial and physiological), joins
  * them by `(athleteId, windowEnd)` over a single tumbling event-time
  * window, and produces one `EnrichedAthleteEvent` per completed window.
  *
  * The state machine is a pure fold: `stepSpatial` and `stepPhysio` each
  * take the current `WindowState` and one event, and return the new state
  * plus any windows that fired. The caller wires both into a merged
  * stream and runs `ZStream.mapAccum` over it.
  *
  * **Window boundary.** A window for `(athleteId, windowEnd)` is opened
  * when the first event (spatial or physio) lands in it. The window's
  * end is `windowEndFor(event.ts, config)`, aligned to epoch with the
  * configured `sizeMs`.
  *
  * **Firing rule.** A window fires when **both** of the following hold:
  *   - the spatial accumulator for the key has data, AND
  *   - the physio accumulator for the key has data, AND
  *   - the **join watermark** `min(spatialWm(athleteId), physioWm(athleteId))`
  *     has crossed `windowEnd`.
  *
  * The join buffer holds whichever side arrived first until both
  * conditions hold. If one stream is silent past `idlenessMs`, `tickIdle`
  * drops the half-pair (it can't produce a complete enriched event).
  *
  * **Watermarks.** The two streams have independent per-athlete
  * watermarks. Each `step*` advances its own watermark; the join
  * watermark is derived as the min of the two. A window fires only when
  * both streams have advanced past it.
  */
object EventTimeWindow:

  // ============================================================
  // Step functions
  // ============================================================

  /** One transition for the spatial stream: consume a spatial event,
    * update the spatial accumulator + spatial watermark, and fire any
    * windows whose join watermark has crossed.
    */
  def stepSpatial(
    state: WindowState,
    event: SpatialEvent,
    config: WindowConfig,
    nowWallClockMs: Long,
    envelopeFor: (SpatialEvent, Long) => FeatureEnvelope
  ): (WindowState, Chunk[EnrichedAthleteEvent]) =
    val athleteId = event.athleteId
    val windowEnd = windowEndFor(event.ts, config)

    val spatialWmAfter =
      WatermarkTracker.advance(
        state.spatialWatermarks,
        athleteId,
        event.ts,
        config.allowedLatenessMs,
        nowWallClockMs
      )

    val key = (athleteId, windowEnd)
    val accBefore =
      state.spatialAccs.get(key).getOrElse(SpatialAccumulator.empty)
    val accAfter = WindowAggregator.addSpatial(accBefore, event)

    val spatialAccsAfter = state.spatialAccs.updated(key, accAfter)

    val (remainingSpatial, remainingPhysio, remainingBuffer, fired) =
      fireWhenReady(
        spatialAccs = spatialAccsAfter,
        physioAccs  = state.physioAccs,
        joinBuffer  = state.joinBuffer,
        spatialWm   = spatialWmAfter,
        physioWm    = state.physioWatermarks,
        athleteId   = athleteId,
        envelopeFor = envelopeFor
      )

    (
      state.copy(
        spatialAccs       = remainingSpatial,
        physioAccs        = remainingPhysio,
        joinBuffer        = remainingBuffer,
        spatialWatermarks = spatialWmAfter
      ),
      Chunk.fromIterable(fired)
    )

  /** One transition for the physiological stream: consume a physio
    * event, update the physio accumulator + physio watermark, and fire
    * any windows whose join watermark has crossed.
    *
    * The physio event's `ts` is assumed to be **already aligned to
    * epoch-ms** by the `PhysioAligner` upstream.
    */
  def stepPhysio(
    state: WindowState,
    event: PhysioEvent,
    config: WindowConfig,
    nowWallClockMs: Long,
    envelopeFor: (SpatialEvent, Long) => FeatureEnvelope
  ): (WindowState, Chunk[EnrichedAthleteEvent]) =
    val athleteId = event.athleteId
    val windowEnd = windowEndFor(event.ts, config)

    val physioWmAfter =
      WatermarkTracker.advance(
        state.physioWatermarks,
        athleteId,
        event.ts,
        config.allowedLatenessMs,
        nowWallClockMs
      )

    val key = (athleteId, windowEnd)
    val accBefore =
      state.physioAccs.get(key).getOrElse(PhysioAccumulator.empty)
    val accAfter = WindowAggregator.addPhysio(accBefore, event)

    val physioAccsAfter = state.physioAccs.updated(key, accAfter)

    val (remainingSpatial, remainingPhysio, remainingBuffer, fired) =
      fireWhenReady(
        spatialAccs = state.spatialAccs,
        physioAccs  = physioAccsAfter,
        joinBuffer  = state.joinBuffer,
        spatialWm   = state.spatialWatermarks,
        physioWm    = physioWmAfter,
        athleteId   = athleteId,
        envelopeFor = envelopeFor
      )

    (
      state.copy(
        spatialAccs      = remainingSpatial,
        physioAccs       = remainingPhysio,
        joinBuffer       = remainingBuffer,
        physioWatermarks = physioWmAfter
      ),
      Chunk.fromIterable(fired)
    )

  // ============================================================
  // Idleness handling
  // ============================================================

  /** Idle-athlete advancement: push a silent athlete's watermarks
    * forward so its pending windows can fire (or be dropped).
    *
    * Called from a `ZStream.tick` merged into the pipeline, once per
    * `idlenessMs` of wall clock.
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

      val (remainingSpatial, remainingPhysio, remainingBuffer, ready) =
        fireWhenReady(
          spatialAccs = current.spatialAccs,
          physioAccs  = current.physioAccs,
          joinBuffer  = current.joinBuffer,
          spatialWm   = spatialWmAfter,
          physioWm    = physioWmAfter,
          athleteId   = athleteId,
          envelopeFor = envelopeFor
        )

      current = current.copy(
        spatialAccs       = remainingSpatial,
        physioAccs        = remainingPhysio,
        joinBuffer        = remainingBuffer,
        spatialWatermarks = spatialWmAfter,
        physioWatermarks  = physioWmAfter
      )
      fired ++= ready
    }

    (current, Chunk.fromIterable(fired.toSeq))

  // ============================================================
  // Internals
  // ============================================================

  /** The window end for an event at `eventTs`, aligned to epoch.
    * Half-open interval `[start, end)`, same as Flink's
    * `TumblingEventTimeWindows` with no offset.
    */
  private def windowEndFor(eventTs: Long, config: WindowConfig): Long =
    val size = config.sizeMs
    ((eventTs / size) + 1) * size

  /** Attempt to fire every window for `athleteId` whose join watermark
    * has crossed.
    *
    * A window fires when:
    *   - the spatial accumulator has data (`lastEvent.isDefined`),
    *   - the physio accumulator has data,
    *   - `min(spatialWm, physioWm) >= windowEnd`.
    *
    * The join buffer coordinates the two sides: if one side is ready
    * but the other isn't, the ready side is buffered. When both are
    * ready and the join watermark has crossed, the window fires.
    */
  private def fireWhenReady(
    spatialAccs: Map[(String, Long), SpatialAccumulator],
    physioAccs: Map[(String, Long), PhysioAccumulator],
    joinBuffer: Map[(String, Long), JoinBufferEntry],
    spatialWm: WatermarkState,
    physioWm: WatermarkState,
    athleteId: String,
    envelopeFor: (SpatialEvent, Long) => FeatureEnvelope
  ): (
    Map[(String, Long), SpatialAccumulator],
    Map[(String, Long), PhysioAccumulator],
    Map[(String, Long), JoinBufferEntry],
    Vector[EnrichedAthleteEvent]
  ) =
    var remainingSpatial = spatialAccs
    var remainingPhysio  = physioAccs
    var remainingBuffer  = joinBuffer
    val fired = Vector.newBuilder[EnrichedAthleteEvent]

    val joinWm: Option[Long] =
      for
        sWm <- spatialWm.watermarkFor(athleteId)
        pWm <- physioWm.watermarkFor(athleteId)
      yield math.min(sWm, pWm)

    joinWm.foreach { jwm =>
      val candidateKeys: Set[(String, Long)] =
        spatialAccs.keysIterator.filter(_._1 == athleteId).toSet ++
          physioAccs.keysIterator.filter(_._1 == athleteId).toSet ++
            joinBuffer.keysIterator.filter(_._1 == athleteId).toSet

      candidateKeys.foreach { key =>
        val windowEnd = key._2
        if jwm >= windowEnd then
          val spatialAcc = remainingSpatial.get(key)
          val physioAcc  = remainingPhysio.get(key)

          (spatialAcc, physioAcc) match
            case (Some(sAcc), Some(pAcc)) if sAcc.lastEvent.isDefined =>
              // Both sides present — fire.
              val lastSpatialEvent = sAcc.lastEvent.get   // safe: guarded by isDefined
              val envelope = envelopeFor(lastSpatialEvent, windowEnd)
              val spatial = WindowAggregator.resultSpatial(sAcc, windowEnd)
              val physio  = WindowAggregator.resultPhysio(pAcc, windowEnd)

              fired += EnrichedAthleteEvent(
                envelope = envelope,
                spatial  = spatial,
                physio   = physio
              )

              remainingSpatial = remainingSpatial - key
              remainingPhysio  = remainingPhysio  - key
              remainingBuffer  = remainingBuffer  - key

            case (Some(sAcc), None) if sAcc.lastEvent.isDefined =>
              // Spatial is ready, physio isn't. Buffer the spatial side.
              val lastEvent = sAcc.lastEvent.get   // safe: guarded by isDefined
              val envelope  = envelopeFor(lastEvent, windowEnd)
              val spatial  = WindowAggregator.resultSpatial(sAcc, windowEnd)
              remainingBuffer = remainingBuffer.updated(
                key,
                JoinBufferEntry.WaitingForPhysio(envelope, spatial)
              )

            case (None, Some(pAcc)) =>
              // Physio is ready, spatial isn't. Buffer the physio side.
              val physio = WindowAggregator.resultPhysio(pAcc, windowEnd)
              remainingBuffer = remainingBuffer.updated(
                key,
                JoinBufferEntry.WaitingForSpatial(physio)
              )

            case _ =>
              // Neither side present (or spatial present but empty) —
              // defensive: drop the stale key from the buffer if it's there.
              remainingBuffer = remainingBuffer - key
      }
    }

    (remainingSpatial, remainingPhysio, remainingBuffer, fired.result())
