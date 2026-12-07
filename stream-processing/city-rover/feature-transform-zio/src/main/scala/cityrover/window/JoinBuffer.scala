package cityrover.window

import cityrover.model.{
  AthleteWindowPayload,
  FeatureEnvelope,
  PhysioWindowPayload
}


/** Entry in the join buffer for a `(athleteId, windowEnd)` key.
  *
  * The join is **windowed**, not pairwise. For each window, the two
  * streams' accumulators independently aggregate their events, and the
  * join buffer holds whichever side arrived first until the other side
  * is ready (or until idleness forces a fire).
  *
  * Two cases:
  *
  *   - `WaitingForPhysio`: the spatial side has fired (or is ready),
  *     holding a complete `FeatureEnvelope` + `AthleteWindowPayload`.
  *     The physio side hasn't arrived yet. The entry waits for the
  *     physio accumulator to be present in `WindowState.physioAccs`
  *     for the same key, then the window fires.
  *
  *   - `WaitingForSpatial`: the physio side has fired, holding a
  *     complete `PhysioWindowPayload`. The spatial side hasn't arrived
  *     yet. The entry waits for the spatial accumulator to be present
  *     in `WindowState.spatialAccs` for the same key, then the window
  *     fires.
  *
  * **Why the envelope is in `WaitingForPhysio` but not in
  * `WaitingForSpatial`:** The envelope (`FeatureEnvelope`) carries the
  * spatial snapshot (`ts`, `lat`, `lon`, `speed`, `heading`) and the
  * `athleteId`/`windowEndTs`. It's built from the **last spatial event**
  * in the window, so it's only available when the spatial side has data.
  * When the physio side arrives first, there's no spatial snapshot yet;
  * the envelope is built when the spatial side arrives and the window
  * fires. So `WaitingForSpatial` holds only the physio payload; the
  * envelope comes later.
  *
  * **What "fired" means here:** The spatial accumulator is "ready" when
  * its watermark has crossed the window's end (the same condition as
  * the single-stream design). The physio accumulator is "ready" when
  * its watermark has crossed the window's end. The join buffer entry is
  * created when the *first* side becomes ready; the entry is removed
  * when the *second* side becomes ready and the window fires.
  *
  * **State size:** Each entry holds a complete envelope + payload (for
  * `WaitingForPhysio`) or a complete physio payload (for
  * `WaitingForSpatial`). The envelope is ~100 bytes; the spatial payload
  * is ~100 bytes; the physio payload is ~50 bytes. So each entry is
  * small (~250 bytes max). The join buffer's total size is the number
  * of `(athleteId, windowEnd)` keys where one side has arrived and the
  * other hasn't — a function of the **latency difference** between the
  * streams, not their rate difference. If the physio stream lags the
  * spatial stream by 2 seconds, the join buffer holds ~2 seconds' worth
  * of windows waiting for their physio counterparts.
  */
enum JoinBufferEntry:

  /** The spatial side is ready; waiting for the physio side. */
  case WaitingForPhysio(
    envelope: FeatureEnvelope,
    features: AthleteWindowPayload
  )

  /** The physio side is ready; waiting for the spatial side. */
  case WaitingForSpatial(
    physio: PhysioWindowPayload
  )
