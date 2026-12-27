package cityrover.window

import cityrover.model.{
  SpatialWindowPayload,
  PhysioEvent,
  PhysioWindowPayload,
  SpatialEvent
}
import cityrover.util.GeoUtils.haversine


/** Pure feature math for the two-stream window state.
  *
  * Four functions, two per stream:
  *
  *   Spatial:
  *     - `addSpatial(acc, ev)`      : fold a spatial event into its accumulator
  *     - `resultSpatial(acc, wEnd)` : convert the accumulator to `SpatialWindowPayload`
  *
  *   Physiological:
  *     - `addPhysio(acc, ev)`      : fold a physio event into its accumulator
  *     - `resultPhysio(acc, wEnd)` : convert the accumulator to `PhysioWindowPayload`
  *
  * The spatial formulas are the union of the previous four window
  * formulas (`add5s` + `add30s` + `add1m` + `add5m` merged into one),
  * applied over the single configurable window. The physio formulas
  * are the paper's five physiological features (HR, HRV, PPG quality,
  * motion intensity, motion artifact ratio), computed from the raw
  * samples held in the accumulator.
  *
  * `add*` also records `lastSeenTs` and `lastEvent`, so the window
  * state machine can detect idleness and build a correct
  * `FeatureEnvelope` from the true "latest event in the window" (not
  * the event that happened to advance the watermark).
  *
  * All functions are pure — no ZIO, no metrics, no envelope construction.
  * Those concerns live in `EventTimeWindow` and `Main`.
  */
object WindowAggregator:

  // ============================================================
  // Spatial stream
  // ============================================================

  /** Fold one spatial event into the accumulator.
    *
    * Every field is updated incrementally:
    *   - speedSum / speedSumSq / count: running sums for mean + variance
    *   - speedMax / speedMin: per-event extremes
    *   - firstHeading / lastHeading: for headingChange
    *   - prevSpeed / prevAccel: for accelerationAvg and jerkAvg
    *   - prevHeading: for turnRateAvg
    *   - stopsCount: events with speed < 0.5
    *   - distance / prevLat / prevLon: haversine accumulation
    *
    * `lastSeenTs` and `lastEvent` are set on every event, so the
    * window state machine can detect idleness and build the envelope
    * from the true last event.
    */
  def addSpatial(acc: SpatialAccumulator, ev: SpatialEvent): SpatialAccumulator =
    val newAccel: Option[Double] =
      acc.prevSpeed.map(prev => ev.speed - prev)

    val newAccelSum =
      newAccel.fold(acc.accelSum)(a => acc.accelSum + a)

    val newJerkDelta =
      for
        curr <- newAccel
        prev <- acc.prevAccel
      yield curr - prev
    val newJerkSum   = newJerkDelta.fold(acc.jerkSum)(j => acc.jerkSum + j)
    val newJerkCount = newJerkDelta.fold(acc.jerkCount)(_ => acc.jerkCount + 1L)

    val newTurnDelta = acc.prevHeading.map(ph => math.abs(ev.heading - ph))
    val newTurnSum   = newTurnDelta.fold(acc.turnSum)(t => acc.turnSum + t)
    val newTurnCount = newTurnDelta.fold(acc.turnCount)(_ => acc.turnCount + 1L)

    val newDistance =
      (acc.prevLat, acc.prevLon) match
        case (Some(plat), Some(plon)) =>
          acc.distance + haversine(plat, plon, ev.lat, ev.lon)
        case _ =>
          acc.distance

    acc.copy(
      speedSum     = acc.speedSum + ev.speed,
      speedSumSq   = acc.speedSumSq + ev.speed * ev.speed,
      speedMax     = math.max(acc.speedMax, ev.speed),
      speedMin     = math.min(acc.speedMin, ev.speed),
      count        = acc.count + 1L,
      firstHeading = acc.firstHeading.orElse(Some(ev.heading)),
      lastHeading  = Some(ev.heading),
      prevSpeed    = Some(ev.speed),
      prevAccel    = newAccel.orElse(acc.prevAccel),
      prevHeading  = Some(ev.heading),
      accelSum     = newAccelSum,
      jerkSum      = newJerkSum,
      jerkCount    = newJerkCount,
      turnSum      = newTurnSum,
      turnCount    = newTurnCount,
      stopsCount   = if ev.speed < 0.5 then acc.stopsCount + 1L else acc.stopsCount,
      distance     = newDistance,
      prevLat      = Some(ev.lat),
      prevLon      = Some(ev.lon),
      lastSeenTs   = ev.ts,
      lastEvent    = Some(ev)
    )

  /** Convert the spatial accumulator to its wire-facing payload.
    *
    * Called only when a window fires, which requires `count > 0` (an
    * empty accumulator never fires). The `speedMax` / `speedMin` guards
    * against the `Double.MinValue` / `Double.MaxValue` sentinels leaking
    * if the accumulator somehow has `count == 0` — defensive, not a
    * real path.
    */
  def resultSpatial(
    acc: SpatialAccumulator,
    windowEndTs: Long
  ): SpatialWindowPayload =
    val count = acc.count
    val speedAvg =
      if count > 0 then acc.speedSum / count else 0.0
    val speedVar =
      if count > 0 then acc.speedSumSq / count - speedAvg * speedAvg else 0.0
    val speedStd =
      math.sqrt(math.max(speedVar, 0.0))

    val accelAvg =
      if count > 1 then acc.accelSum / (count - 1) else 0.0
    val jerkAvg =
      if acc.jerkCount > 0 then acc.jerkSum / acc.jerkCount else 0.0
    val turnAvg =
      if acc.turnCount > 0 then acc.turnSum / acc.turnCount else 0.0
    val headingChange =
      (acc.firstHeading, acc.lastHeading) match
        case (Some(first), Some(last)) => math.abs(last - first)
        case _                         => 0.0
    val idleRatio =
      if count > 0 then acc.stopsCount.toDouble / count.toDouble else 0.0

    SpatialWindowPayload(
      speedAvg        = speedAvg,
      speedStd        = speedStd,
      speedMax        = if count > 0 then acc.speedMax else 0.0,
      speedMin        = if count > 0 then acc.speedMin else 0.0,
      accelerationAvg = accelAvg,
      jerkAvg         = jerkAvg,
      turnRateAvg     = turnAvg,
      headingChange   = headingChange,
      stopsCount      = acc.stopsCount.toInt,
      distance        = acc.distance,
      idleRatio       = idleRatio,
      updatedAt       = windowEndTs
    )

  // ============================================================
  // Physiological stream
  // ============================================================

  /** Fold one physio event into the accumulator.
    *
    * Unlike the spatial accumulator, which holds running sums, the
    * physio accumulator holds **raw samples** — the vectors grow by
    * one element per event. This is what makes the physio state the
    * dominant checkpoint component.
    *
    * The accelerometer magnitude is computed at `add` time (once per
    * event), not at `result` time (once per window), so the aggregate
    * is a pure function of the vectors.
    */
  def addPhysio(acc: PhysioAccumulator, ev: PhysioEvent): PhysioAccumulator =
    val accelMag = math.sqrt(
      ev.wideRangeAccelX * ev.wideRangeAccelX +
      ev.wideRangeAccelY * ev.wideRangeAccelY +
      ev.wideRangeAccelZ * ev.wideRangeAccelZ
    )

    acc.copy(
      rPeakTimestamps =
        if ev.isRPeak then acc.rPeakTimestamps :+ ev.ts
        else acc.rPeakTimestamps,
      ppgSamples      = acc.ppgSamples :+ ev.wristPpg,
      ecgSamples      = acc.ecgSamples :+ ev.chestEcg,
      accelMagnitudes = acc.accelMagnitudes :+ accelMag,
      count           = acc.count + 1L,
      lastSeenTs      = ev.ts,
      lastEvent       = Some(ev)
    )

  /** Convert the physio accumulator to its wire-facing payload.
    *
    * The five features:
    *
    *   - heartRateAvg = 60000 / mean(diff(rPeakTimestamps))
    *     Requires at least 2 R-peaks (1 RR interval); otherwise 0.0.
    *
    *   - hrvRmssd = sqrt(mean(diff(diff(rPeakTimestamps))²))
    *     Requires at least 3 R-peaks (2 RR intervals); otherwise 0.0.
    *
    *   - ppgSignalQuality = max(0, pearson(ppgSamples, ecgSamples))
    *     Requires both signals to have non-zero variance; otherwise 0.0.
    *     Clamped to [0, 1] — negative correlation is "no useful signal."
    *
    *   - motionIntensity = mean(accelMagnitudes)
    *     0.0 if the window has no samples.
    *
    *   - motionArtifactRatio = count(accelMagnitudes > threshold) / count
    *     0.0 if the window has no samples.
    *
    * `threshold` is the accelerometer magnitude above which the sample
    * is considered "motion-corrupted." A fixed constant (0.3 m/s²) is
    * used here; if the paper's experiments need a different value, it
    * becomes a parameter to `resultPhysio` and a config key.
    */
  def resultPhysio(
    acc: PhysioAccumulator,
    windowEndTs: Long
  ): PhysioWindowPayload =
    val motionThreshold = 3.0 // m/s² from the window mean; tune on data

    val (heartRateAvg, hrvRmssd) = computeHeart(acc.rPeakTimestamps)
    val ppgQuality = computePpgQuality(
      acc.ppgSamples,
      if heartRateAvg > 0 then 60000.0 / heartRateAvg else 0.0
    )

    val mags = acc.accelMagnitudes
    val meanMag = if mags.nonEmpty then mags.sum / mags.size else 0.0
    val deviations = mags.map(m => math.abs(m - meanMag))
    val motionIntensity =
      if mags.nonEmpty then deviations.sum / mags.size else 0.0
    val motionArtifactRatio =
      if mags.nonEmpty then deviations.count(_ > motionThreshold).toDouble / mags.size
      else 0.0

    PhysioWindowPayload(
      heartRateAvg        = heartRateAvg,
      hrvRmssd            = hrvRmssd,
      ppgSignalQuality    = ppgQuality,
      motionIntensity     = motionIntensity,
      motionArtifactRatio = motionArtifactRatio,
      updatedAt           = windowEndTs
    )

  // ============================================================
  // Physiological feature math
  // ============================================================

  /** (heart rate, RMSSD), ignoring intervals >20% from the window median. */
  private def computeHeart(rPeaks: Vector[Long]): (Double, Double) =
    val peaks = rPeaks.distinct.sorted
    val rr = peaks.zip(peaks.drop(1)).map { case (a, b) => (b - a).toDouble }
    if rr.isEmpty then (0.0, 0.0)
    else
      val median = rr.sorted.apply(rr.size / 2)
      def valid(x: Double) = math.abs(x - median) <= 0.2 * median

      val good = rr.filter(valid)
      val hr = if good.nonEmpty then 60000.0 / (good.sum / good.size) else 0.0

      // differences only between intervals that were originally adjacent
      val diffs = rr.zip(rr.drop(1)).collect {
        case (a, b) if valid(a) && valid(b) => b - a
      }
      val rmssd =
        if diffs.nonEmpty then math.sqrt(diffs.map(d => d * d).sum / diffs.size)
        else 0.0
      (hr, rmssd)

  /** PPG periodicity: autocorrelation at a lag of one heartbeat, in [0, 1]. */
  private def computePpgQuality(ppg: Vector[Double], meanRrMs: Double): Double =
    val lag = math.round(meanRrMs * 256.0 / 1000.0).toInt
    if lag < 1 || ppg.size <= lag then 0.0
    else
      val mean = ppg.sum / ppg.size
      val x = ppg.map(_ - mean)
      val a = x.dropRight(lag)
      val b = x.drop(lag)
      val denom = math.sqrt(a.map(v => v * v).sum * b.map(v => v * v).sum)
      if denom == 0.0 then 0.0
      else math.max(0.0, math.min(1.0, a.zip(b).map((p, q) => p * q).sum / denom))
