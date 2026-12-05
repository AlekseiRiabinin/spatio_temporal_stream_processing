package cityrover.model


/** Domain representation of the physiological window aggregates.
  *
  * Produced by `WindowAggregator.resultPhysio(acc, windowEndTs)` when a
  * window fires. Mirrors the `cityrover.telemetry.PhysioWindowFeatures`
  * proto message field-for-field; `toProtobuf` in `EnrichedEvent.scala`
  * copies each field directly.
  *
  * Field semantics (all computed over the raw `PhysioEvent` samples
  * accumulated in the window, ~1280 samples at 256 Hz for a 5 s window):
  *
  *   heartRateAvg
  *     Mean heart rate in bpm, derived from the R-peak timestamps:
  *
  *       meanRR = mean(diff(rPeakTimestamps))       // ms
  *       heartRateAvg = 60000 / meanRR              // bpm
  *
  *     If fewer than two R-peaks were detected in the window, the
  *     result is 0.0 (no valid RR interval). The aggregate is
  *     "not computable" rather than "wrong" — the writer can treat 0.0
  *     as a sentinel for "insufficient data" if needed.
  *
  *   hrvRmssd
  *     Root mean square of successive RR-interval differences, in ms:
  *
  *       rmdssd = sqrt(mean(diff(diff(rPeakTimestamps))²))
  *
  *     Requires at least three R-peaks (two successive RR intervals)
  *     for a meaningful value; otherwise 0.0. This is the standard
  *     short-term HRV metric used in wearable studies.
  *
  *   ppgSignalQuality
  *     Pearson correlation between the wrist PPG and the chest ECG
  *     over the window, in [0, 1]. A high correlation means the PPG
  *     is tracking the cardiac cycle well; a low value means motion
  *     artifacts or poor contact. If the correlation is negative
  *     (signals out of phase), it is clamped to 0.0 — negative
  *     correlation is "no useful signal," not "anti-quality."
  *
  *     If either signal has zero variance in the window (flat line),
  *     the correlation is undefined; the result is 0.0.
  *
  *   motionIntensity
  *     Mean magnitude of the wide-range accelerometer, in m/s²:
  *
  *       motionIntensity = mean(sqrt(ax² + ay² + az²))
  *
  *     The wide-range accelerometer is used because the low-noise one
  *     saturates during running/cycling. This is the "how much did the
  *     wrist move" signal, independent of whether the movement
  *     corrupted the PPG.
  *
  *   motionArtifactRatio
  *     Fraction of samples where the accelerometer magnitude exceeded
  *     a fixed threshold (e.g. 0.3 m/s²), in [0, 1]. A high ratio means
  *     the window was dominated by motion, so the PPG/HRV values are
  *     likely unreliable. This is the "how much of the window was too
  *     noisy to trust the PPG" signal.
  *
  *   updatedAt
  *     Event-time window boundary in epoch-ms. Mirrors `windowEndTs`;
  *     the writer uses it to bind the per-row Cassandra
  *     `updated_at` column without re-reading the envelope.
  *
  * All fields are non-optional. The window aggregator always produces a
  * complete payload — a window only fires when the physio stream has
  * contributed at least one sample (the join buffer ensures both streams
  * are present at fire time). Degenerate inputs (fewer than two R-peaks,
  * flat signals, empty accel) produce 0.0 for the affected fields, which
  * is the correct "no signal" representation for the aggregate.
  */
final case class PhysioWindowPayload(
  heartRateAvg: Double,
  hrvRmssd: Double,
  ppgSignalQuality: Double,
  motionIntensity: Double,
  motionArtifactRatio: Double,
  updatedAt: Long
)
