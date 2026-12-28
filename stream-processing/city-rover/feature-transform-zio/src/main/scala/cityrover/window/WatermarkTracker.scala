package cityrover.window


/** Per-athlete, per-stream watermark tracking.
  *
  *   - `advance` on every event: `wm = max(currentWm, ts - allowedLatenessMs)`,
  *     so out-of-order events don't move the watermark backwards.
  *   - `advanceForIdleness` on the idle tick: if nothing has ARRIVED for
  *     `idlenessMs` of wall-clock time,
  *     `wm = max(currentWm, now - allowedLatenessMs - idlenessMs)`.
  *
  * The transform job keeps two `WatermarkState` values, one for the spatial
  * and one for the physio stream. The join watermark is
  * `min(spatialWm, physioWm)`, computed in `EventTimeWindow.fireWhenReady`.
  *
  * Idle advancement assumes event time stays close to wall-clock time
  * (paced replay). It is not valid for bulk loads or long backlogs.
  *
  * All timestamps are milliseconds since the epoch.
  */

/** Immutable watermark state for a set of athletes.
  *
  * `watermarks`:    athleteId -> current watermark (event time)
  * `lastEventTs`:   athleteId -> event time of the most recent event
  * `lastAdvanceTs`: athleteId -> wall clock when the last event ARRIVED
  */
final case class WatermarkState(
  watermarks: Map[String, Long],
  lastEventTs: Map[String, Long],
  lastAdvanceTs: Map[String, Long]
):
  def watermarkFor(athleteId: String): Option[Long] = watermarks.get(athleteId)
  def lastEventFor(athleteId: String): Option[Long] = lastEventTs.get(athleteId)


object WatermarkState:
  val empty: WatermarkState = WatermarkState(Map.empty, Map.empty, Map.empty)


object WatermarkTracker:

  /** Advance the watermark for one athlete on an incoming event.
    *
    * `nowWallClockMs` is stored as the arrival time used for idleness;
    * it is not part of the watermark formula.
    */
  def advance(
    state: WatermarkState,
    athleteId: String,
    eventTs: Long,
    allowedLatenessMs: Long,
    nowWallClockMs: Long
  ): WatermarkState =
    val candidate = eventTs - allowedLatenessMs
    val newWm = state.watermarks.get(athleteId).fold(candidate)(math.max(_, candidate))

    state.copy(
      watermarks    = state.watermarks.updated(athleteId, newWm),
      lastEventTs   = state.lastEventTs.updated(athleteId, eventTs),
      lastAdvanceTs = state.lastAdvanceTs.updated(athleteId, nowWallClockMs)
    )

  /** Advance the watermark of a silent athlete from the wall clock.
    *
    * No-op if the athlete has never been seen on this stream, or if an
    * event arrived less than `idlenessMs` ago. `lastAdvanceTs` is left
    * unchanged, so the watermark keeps moving on later ticks.
    */
  def advanceForIdleness(
    state: WatermarkState,
    athleteId: String,
    allowedLatenessMs: Long,
    idlenessMs: Long,
    nowWallClockMs: Long
  ): WatermarkState =
    state.lastAdvanceTs.get(athleteId) match
      case Some(lastArrival) if nowWallClockMs - lastArrival >= idlenessMs =>
        val candidate = nowWallClockMs - allowedLatenessMs - idlenessMs
        val newWm = state.watermarks.get(athleteId).fold(candidate)(math.max(_, candidate))
        state.copy(watermarks = state.watermarks.updated(athleteId, newWm))
      case _ => state

  /** Drop an athlete's entries. */
  def evict(state: WatermarkState, athleteId: String): WatermarkState =
    state.copy(
      watermarks    = state.watermarks - athleteId,
      lastEventTs   = state.lastEventTs - athleteId,
      lastAdvanceTs = state.lastAdvanceTs - athleteId
    )
