package cityrover.window

import cityrover.model.{
  AthleteWindowPayload,
  PhysioEvent,
  PhysioWindowPayload,
  TelemetryEvent
}
import cityrover.util.GeoUtils.haversine


/** Pure feature math for the two-stream window state.
  *
  * Four functions, two per stream:
  *
  *   Spatial:
  *     - `addSpatial(acc, ev)`    : fold a spatial event into its accumulator
  *     - `resultSpatial(acc, wEnd)` : convert the accumulator to `AthleteWindowPayload`
  *
  *   Physiological:
  *     - `addPhysio(acc, ev)`     : fold a physio event into its accumulator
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
  def addSpatial(acc: SpatialAccumulator, ev: TelemetryEvent): SpatialAccumulator =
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
  ): AthleteWindowPayload =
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
        case _                          => 0.0
    val idleRatio =
      if count > 0 then acc.stopsCount.toDouble / count.toDouble else 0.0

    AthleteWindowPayload(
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
    val motionArtifactThreshold = 0.3   // m/s²

    val heartRateAvg = computeHeartRate(acc.rPeakTimestamps)
    val hrvRmssd     = computeRmssd(acc.rPeakTimestamps)
    val ppgQuality   = computePpgQuality(acc.ppgSamples, acc.ecgSamples)
    val motionIntensity =
      if acc.accelMagnitudes.nonEmpty then
        acc.accelMagnitudes.sum / acc.accelMagnitudes.size
      else 0.0
    val motionArtifactRatio =
      if acc.accelMagnitudes.nonEmpty then
        acc.accelMagnitudes.count(_ > motionArtifactThreshold).toDouble /
          acc.accelMagnitudes.size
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

  /** `heartRateAvg = 60000 / mean(RR interval)`, where RR intervals are
    * the successive differences of R-peak timestamps (in ms).
    *
    * Returns 0.0 if fewer than 2 R-peaks (no valid RR interval) or if
    * the mean RR is 0.
    */
  private def computeHeartRate(rPeaks: Vector[Long]): Double =
    if rPeaks.size < 2 then 0.0
    else
      val rrIntervals = rPeaks.sliding(2).map { case Vector(a, b) => (b - a).toDouble }.toVector
      val meanRR = rrIntervals.sum / rrIntervals.size
      if meanRR > 0.0 then 60000.0 / meanRR else 0.0

  /** `hrvRmssd = sqrt(mean(diff(RR)²))`, where RR is the successive
    * differences of R-peak timestamps.
    *
    * Returns 0.0 if fewer than 3 R-peaks (no second-order difference).
    */
  private def computeRmssd(rPeaks: Vector[Long]): Double =
    if rPeaks.size < 3 then 0.0
    else
      val rrIntervals = rPeaks.sliding(2).map { case Vector(a, b) => (b - a).toDouble }.toVector
      val rrDiffs = rrIntervals.sliding(2).map { case Vector(a, b) => b - a }.toVector
      val meanSquared = rrDiffs.map(d => d * d).sum / rrDiffs.size
      math.sqrt(meanSquared)

  /** Pearson correlation between PPG and ECG, clamped to [0, 1].
    *
    * Returns 0.0 if the two vectors differ in length, have fewer than
    * 2 samples, or either has zero variance.
    */
  private def computePpgQuality(ppg: Vector[Double], ecg: Vector[Double]): Double =
    if ppg.size != ecg.size || ppg.size < 2 then 0.0
    else
      val n = ppg.size.toDouble
      val meanPpg = ppg.sum / n
      val meanEcg = ecg.sum / n

      val cov =
        ppg.zip(ecg).map { case (p, e) => (p - meanPpg) * (e - meanEcg) }.sum / n
      val varPpg =
        ppg.map(p => (p - meanPpg) * (p - meanPpg)).sum / n
      val varEcg =
        ecg.map(e => (e - meanEcg) * (e - meanEcg)).sum / n

      val denom = math.sqrt(varPpg * varEcg)
      if denom == 0.0 then 0.0
      else math.max(0.0, math.min(1.0, cov / denom))
