package cityrover.window


/** Per-athlete watermark tracking, replacing Flink's `WatermarkStrategy`.
  *
  * In Flink, `forBoundedOutOfOrderness(5s)` advances a single job-wide
  * watermark as `max(ts) - allowedLateness`, and `withIdleness(30s)`
  * lets idle sources be excluded so the watermark can still advance.
  * Here we do the same thing, but per athlete and per stream:
  *
  *   - `advance` on every event: `wm = max(currentWm, ts - allowedLatenessMs)`
  *     so out-of-order events don't regress the watermark.
  *   - `advanceForIdleness` on the idle-tick: `wm = max(currentWm,
  *     now - allowedLatenessMs - idlenessMs)` so a silent athlete's
  *     pending windows can still fire (or be dropped).
  *
  * **Two watermark instances:** the transform job maintains two
  * `WatermarkState` values — one for the spatial stream, one for the
  * physiological stream. Each is advanced independently by
  * `EventTimeWindow.stepSpatial` / `stepPhysio`. The **join watermark**
  * is derived as `min(spatialWm(athleteId), physioWm(athleteId))` and is
  * what determines when a window fires (both streams must have advanced
  * past the window end).
  *
  * **Why per-athlete rather than global:** each athlete's events arrive
  * on the same Kafka partition (producer keys by `athleteId`), so
  * per-partition state maps naturally to per-athlete state, and a slow
  * athlete can't stall a fast athlete's window firing. Flink's single
  * job-wide watermark is a consequence of its operator model; ZIO's
  * per-partition streams don't impose that.
  *
  * All timestamps are event-time milliseconds since epoch.
  */

/** Immutable watermark state for a set of athletes.
  *
  * `watermarks`:    athleteId -> current watermark (max seen ts - lateness)
  * `lastEventTs`:   athleteId -> ts of the most recent event (for idleness)
  * `lastAdvanceTs`: athleteId -> wall-clock at the last advance (for ticks)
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
    * Called once per event (`TelemetryEvent` or `PhysioEvent`) as it
    * enters the window state machine. `EventTimeWindow.stepSpatial`
    * calls this with the spatial `WatermarkState`; `stepPhysio` calls
    * it with the physio `WatermarkState`.
    *
    * @param state              current watermark state (per stream)
    * @param athleteId          which athlete the event belongs to
    * @param eventTs            the event's event-time (`ev.ts`, epoch-ms)
    * @param allowedLatenessMs  same knob as Flink's `forBoundedOutOfOrderness`
    * @param nowWallClockMs     wall clock at the time of the event (only
    *                           stored, not used in the watermark formula)
    * @return the updated state; the previous state is not mutated
    */
  def advance(
    state: WatermarkState,
    athleteId: String,
    eventTs: Long,
    allowedLatenessMs: Long,
    nowWallClockMs: Long
  ): WatermarkState =
    val candidate = eventTs - allowedLatenessMs
    val newWm =
      state.watermarks.get(athleteId) match
        case Some(prev) => math.max(prev, candidate)
        case None       => candidate

    state.copy(
      watermarks    = state.watermarks.updated(athleteId, newWm),
      lastEventTs   = state.lastEventTs.updated(athleteId, eventTs),
      lastAdvanceTs = state.lastAdvanceTs.updated(athleteId, nowWallClockMs)
    )

  /** Advance the watermark for one athlete purely from wall clock,
    * without a new event. Used by the idleness tick: an athlete that
    * hasn't sent anything for `idlenessMs` should have its watermark
    * pushed to `now - allowedLatenessMs - idlenessMs`, so its pending
    * windows can fire (or be evicted) rather than lingering forever.
    *
    * If the athlete has never been seen, this is a no-op — there is
    * nothing to advance, and creating a phantom watermark entry would
    * be misleading.
    */
  def advanceForIdleness(
    state: WatermarkState,
    athleteId: String,
    allowedLatenessMs: Long,
    idlenessMs: Long,
    nowWallClockMs: Long
  ): WatermarkState =
    state.lastEventTs.get(athleteId) match
      case None => state
      case Some(lastSeen) =>
        val idleSince = nowWallClockMs - lastSeen
        if idleSince < idlenessMs then state
        else
          val candidate = nowWallClockMs - allowedLatenessMs - idlenessMs
          val newWm =
            state.watermarks.get(athleteId) match
              case Some(prev) => math.max(prev, candidate)
              case None       => candidate
          state.copy(
            watermarks    = state.watermarks.updated(athleteId, newWm),
            lastAdvanceTs = state.lastAdvanceTs.updated(athleteId, nowWallClockMs)
          )

  /** Has a window ending at `windowEndTs` fired for this athlete?
    *
    * Fire rule: `wm >= windowEnd`. This is the same predicate Flink uses
    * (`watermark >= window.maxTimestamp()` for tumbling event-time windows).
    *
    * If the athlete has no watermark yet (never seen an event), returns
    * `false` — no window should fire for an athlete that's never appeared.
    *
    * **Note for the two-stream join:** this predicate is applied to
    * each stream's `WatermarkState` separately. The join watermark is
    * `min(spatialWm, physioWm)`, computed in `EventTimeWindow.fireWhenReady`.
    * This function is not called with the join watermark directly; it's
    * the building block that the join watermark is derived from.
    */
  def shouldFire(
    state: WatermarkState,
    athleteId: String,
    windowEndTs: Long
  ): Boolean =
    state.watermarks.get(athleteId) match
      case Some(wm) => wm >= windowEndTs
      case None     => false

  /** Should an athlete be evicted from the watermark state?
    *
    * We keep watermark entries indefinitely by default (they're tiny —
    * three Longs per athlete), but if the fleet is very large and some
    * athletes never come back, this gives `EventTimeWindow` a way to
    * drop them. The threshold is a multiple of idleness: `idleSince >
    * 2 * idlenessMs` means the athlete has been silent for at least two
    * idle periods, so it's safe to forget.
    */
  def shouldEvict(
    state: WatermarkState,
    athleteId: String,
    idlenessMs: Long,
    nowWallClockMs: Long
  ): Boolean =
    state.lastEventTs.get(athleteId) match
      case None       => false
      case Some(last) => (nowWallClockMs - last) > 2 * idlenessMs

  /** Drop an athlete's watermark and last-seen entries. */
  def evict(state: WatermarkState, athleteId: String): WatermarkState =
    state.copy(
      watermarks    = state.watermarks - athleteId,
      lastEventTs   = state.lastEventTs - athleteId,
      lastAdvanceTs = state.lastAdvanceTs - athleteId
    )
