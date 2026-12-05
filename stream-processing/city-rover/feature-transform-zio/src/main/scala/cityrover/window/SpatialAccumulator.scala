package cityrover.window

import cityrover.model.TelemetryEvent


/** Incremental accumulator for the spatial / motion stream.
  *
  * One accumulator per `(athleteId, windowEnd)`. Updated event-by-event
  * by `WindowAggregator.addSpatial`; converted to an
  * `AthleteWindowPayload` by `WindowAggregator.resultSpatial` when the
  * window fires.
  *
  * The accumulator is **constant-sized** — it does not hold raw events.
  * The `Option`-typed "previous" fields (`prevSpeed`, `prevAccel`,
  * `prevHeading`, `prevLat`, `prevLon`) hold the previous event's value
  * for delta-based features (acceleration, jerk, turn rate, distance).
  * They are `None` until the first event is added, and the aggregator's
  * `addSpatial` uses `fold`/`orElse` to handle the first-event case
  * without branching in `resultSpatial`.
  *
  * All timestamps are epoch-ms event-time.
  *
  * Field-by-field:
  *
  *   speedSum / speedSumSq / count
  *     Running sums for mean and variance.
  *
  *   speedMax / speedMin
  *     Tracked per event. Initialized to `Double.MinValue` / `Double.MaxValue`
  *     so the first event always wins; `resultSpatial` guards against
  *     leaking the sentinel when `count == 0` (which never happens at
  *     fire time, but the guard is cheap).
  *
  *   firstHeading / lastHeading
  *     Used for `headingChange = |last - first|`. Both are `Option`
  *     because the first event sets both; `firstHeading` stays at the
  *     first event's value, `lastHeading` is overwritten on every event.
  *
  *   prevSpeed / prevAccel
  *     For `accelerationAvg = Σ(speed[i] - speed[i-1]) / (count-1)` and
  *     `jerkAvg = Σ(accel[i] - accel[i-1]) / jerkCount`. `prevAccel`
  *     is set only after the second event (the first accel delta).
  *
  *   accelSum / jerkSum / jerkCount
  *     Running sums and counts for the delta-based aggregates.
  *
  *   prevHeading
  *     For `turnRateAvg = Σ|heading[i] - heading[i-1]| / turnCount`.
  *
  *   turnSum / turnCount
  *     Running sums and counts for the turn-rate aggregate.
  *
  *   stopsCount
  *     Number of events with `speed < 0.5` (the "stopped" threshold).
  *     Used for `stopsCount` and `idleRatio = stopsCount / count`.
  *
  *   distance
  *     Sum of haversine distances between consecutive events, in meters.
  *
  *   prevLat / prevLon
  *     Previous event's position, for the haversine distance.
  *
  *   lastSeenTs
  *     Event-time of the most recent event. Used by `EventTimeWindow`
  *     for idleness detection (force-fire when `now - lastSeenTs > idlenessMs`).
  *
  *   lastEvent
  *     The most recent event, kept so `FeatureEnvelope` can be built
  *     from the true "latest event in the window" (not the event that
  *     happened to advance the watermark and trigger the fire).
  */
final case class SpatialAccumulator(
  speedSum: Double,
  speedSumSq: Double,
  speedMax: Double,
  speedMin: Double,
  count: Long,
  firstHeading: Option[Double],
  lastHeading: Option[Double],
  prevSpeed: Option[Double],
  prevAccel: Option[Double],
  prevHeading: Option[Double],
  accelSum: Double,
  jerkSum: Double,
  jerkCount: Long,
  turnSum: Double,
  turnCount: Long,
  stopsCount: Long,
  distance: Double,
  prevLat: Option[Double],
  prevLon: Option[Double],
  lastSeenTs: Long,
  lastEvent: Option[TelemetryEvent]
)

object SpatialAccumulator:

  /** Empty accumulator, before any event is added.
    *
    * The sentinel values:
    *   - `speedMax = Double.MinValue` / `speedMin = Double.MaxValue`:
    *     so the first event's speed always replaces them in
    *     `math.max`/`math.min`.
    *   - `lastSeenTs = Long.MinValue`: so idleness detection ("now -
    *     lastSeenTs > idlenessMs") is always false until the first event
    *     sets a real timestamp.
    *   - Everything else `0.0` / `0L` / `None`: standard zero.
    *
    * `resultSpatial` guards against the sentinel leaking: if
    * `count == 0`, it returns `speedMax = 0.0` and `speedMin = 0.0`
    * instead of the sentinels. But `resultSpatial` is only called at
    * window fire time, which requires `count > 0`, so the guard is
    * defensive, not a real path.
    */
  val empty: SpatialAccumulator = SpatialAccumulator(
    speedSum      = 0.0,
    speedSumSq    = 0.0,
    speedMax      = Double.MinValue,
    speedMin      = Double.MaxValue,
    count         = 0L,
    firstHeading  = None,
    lastHeading   = None,
    prevSpeed     = None,
    prevAccel     = None,
    prevHeading   = None,
    accelSum      = 0.0,
    jerkSum       = 0.0,
    jerkCount     = 0L,
    turnSum       = 0.0,
    turnCount     = 0L,
    stopsCount    = 0L,
    distance      = 0.0,
    prevLat       = None,
    prevLon       = None,
    lastSeenTs    = Long.MinValue,
    lastEvent     = None
  )
