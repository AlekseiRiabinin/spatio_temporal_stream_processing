package cityrover.window

import cityrover.model.PhysioEvent


/** Incremental accumulator for the physiological stream.
  *
  * One accumulator per `(athleteId, windowEnd)`. Updated event-by-event
  * by `WindowAggregator.addPhysio`; converted to a `PhysioWindowPayload`
  * by `WindowAggregator.resultPhysio` when the window fires.
  *
  * Unlike `SpatialAccumulator`, which holds only running sums and a few
  * "previous" values, this accumulator holds **raw samples**:
  *
  *   - `rPeakTimestamps`: the `ts` of every event where `isRPeak = true`.
  *     At ~1 R-peak per second, a 5s window has ~5 timestamps. Small.
  *
  *   - `ppgSamples`: the raw `wristPpg` value of every event. At 256 Hz
  *     over 5s, ~1280 samples.
  *
  *   - `ecgSamples`: the raw `chestEcg` value of every event. At 256 Hz
  *     over 5s, ~1280 samples.
  *
  *   - `accelMagnitudes`: the magnitude `sqrt(ax² + ay² + az²)` of the
  *     wide-range accelerometer, computed at `add` time. At 256 Hz over
  *     5s, ~1280 samples.
  *
  * The raw samples are needed because the five physiological features are
  * **not expressible as simple running sums**:
  *
  *   - `heartRateAvg` = 60000 / mean(diff(rPeakTimestamps)) — needs the
  *     full list of R-peak timestamps (the diff is between consecutive
  *     R-peaks, not consecutive events).
  *
  *   - `hrvRmssd` = sqrt(mean(diff(diff(rPeakTimestamps))²)) — needs the
  *     second-order differences of R-peak timestamps.
  *
  *   - `ppgSignalQuality` = pearson(ppgSamples, ecgSamples) — needs the
  *     full signals to compute the correlation.
  *
  *   - `motionIntensity` = mean(accelMagnitudes) — expressible as a sum,
  *     but kept as a vector for consistency with the other fields.
  *
  *   - `motionArtifactRatio` = count(accelMagnitudes > threshold) / count —
  *     expressible as a count, but kept as a vector.
  *
  * The accumulator could optimize `motionIntensity` and
  * `motionArtifactRatio` to running sums/counts (saving ~1280 doubles
  * per window), but the PPG/ECG correlation needs the full signals
  * anyway, so the vectors are already in the state. The optimization
  * would save ~10 KB per window per athlete; for the paper's state-size
  * experiment, keeping the raw samples is more honest (it reflects what
  * a real implementation would hold) and simpler.
  *
  * **State size:** For a 5-second window at 256 Hz, one accumulator holds
  * ~1280 doubles × 3 vectors (ppg, ecg, accel) + a few R-peak longs.
  * That's ~30 KB per `(athleteId, windowEnd)`. With 18 sessions and ~2
  * in-flight windows per session (the current window plus the one being
  * joined), that's ~1 MB of physio state per pipeline instance. Small in
  * absolute terms, but large enough that the checkpoint policy's
  * "state size" signal is meaningful.
  *
  * **A note on `Vector` vs `Array`:** `Vector[Double]` is immutable and
  * shares structure on append, but each `:+` still allocates a new
  * persistent node. For 1280 appends, that's 1280 small allocations per
  * window per athlete. An `ArrayBuffer[Double]` (mutable) would be
  * cheaper, but mutable state in a checkpointed accumulator is a
  * serialization hazard. The `Vector` is the safer choice — the
  * checkpoint snapshot serializes the whole `Vector`, and restoration
  * produces an equivalent `Vector`. If the append cost becomes a
  * bottleneck, switch to `Array[Double]` with a fixed capacity
  * (window_size × sample_rate), or `ArrayBuffer` with a custom
  * serializer. For the paper's experiments, the `Vector` is fine.
  */
final case class PhysioAccumulator(
  rPeakTimestamps: Vector[Long],
  ppgSamples: Vector[Double],
  ecgSamples: Vector[Double],
  accelMagnitudes: Vector[Double],
  count: Long,
  lastSeenTs: Long,
  lastEvent: Option[PhysioEvent]
)

object PhysioAccumulator:

  /** Empty accumulator, before any event is added.
    *
    *   - `lastSeenTs = Long.MinValue`: sentinel, so idleness detection
    *     is always false until the first event.
    *   - Everything else empty/zero: the vectors start empty and fill
    *     as events are added.
    */
  val empty: PhysioAccumulator = PhysioAccumulator(
    rPeakTimestamps = Vector.empty,
    ppgSamples      = Vector.empty,
    ecgSamples      = Vector.empty,
    accelMagnitudes = Vector.empty,
    count           = 0L,
    lastSeenTs      = Long.MinValue,
    lastEvent       = None
  )
