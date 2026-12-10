package cityrover.window


/** The complete state of the two-stream window machine.
  *
  * One `WindowState` per pipeline instance (or per fiber, if the pipeline
  * uses `groupByKey` for fiber-per-key). It holds everything the window
  * state machine needs to process events and fire windows:
  *
  *   - `spatialAccs`: one `SpatialAccumulator` per `(athleteId, windowEnd)`
  *     for the spatial stream. Constant-sized per entry (running sums +
  *     previous-value Options + last event reference).
  *
  *   - `physioAccs`: one `PhysioAccumulator` per `(athleteId, windowEnd)`
  *     for the physiological stream. Dominated by the raw-sample vectors
  *     (~30 KB per entry at 5s × 256 Hz). This is the largest state
  *     component and the primary signal for the adaptive checkpointing
  *     policy.
  *
  *   - `joinBuffer`: one `JoinBufferEntry` per `(athleteId, windowEnd)`
  *     where one stream's window has fired but the other's hasn't. Holds
  *     whichever side arrived first until the other side completes the
  *     pair. Size is a function of the **latency difference** between
  *     the two streams, not their rate difference.
  *
  *   - `spatialWatermarks`: per-athlete watermark for the spatial stream.
  *     Advanced on every spatial event; determines when a spatial
  *     accumulator's window is ready to fire.
  *
  *   - `physioWatermarks`: per-athlete watermark for the physiological
  *     stream. Advanced on every physio event.
  *
  * **Join watermark:** the window state machine uses
  * `min(spatialWatermark(athleteId), physioWatermark(athleteId))` as the
  * join watermark. A window fires only when the join watermark crosses
  * its end — i.e., both streams have advanced past the window. The join
  * buffer holds the first-arriving side until the second side is ready.
  *
  * **Checkpoint state:** the serialized `WindowState` is what the
  * transform job's checkpoint coordinator snapshots. Its size is:
  *
  *   + |spatialAccs| × ~200 bytes
  *   + |physioAccs| × ~30 KB
  *   + |joinBuffer| × ~250 bytes
  *   + |spatialWatermarks| × ~16 bytes
  *   + |physioWatermarks| × ~16 bytes
  *
  * For 18 sessions and ~2 in-flight windows per session, that's
  * ~1 MB per pipeline instance, dominated by the physio accumulators.
  * The adaptive policy's "state size" signal reads the serialized size
  * of this object.
  *
  * **Thread safety:** `WindowState` is an immutable case class. The
  * `EventTimeWindow` state machine transforms it functionally
  * (`stepSpatial` / `stepPhysio` return a new `WindowState`). No mutable
  * state, no locks. If the pipeline uses `groupByKey` for fiber-per-key,
  * each fiber holds its own `WindowState` — no sharing between fibers.
  *
  * @param spatialAccs       spatial accumulators, keyed by (athleteId, windowEnd)
  * @param physioAccs        physio accumulators, keyed by (athleteId, windowEnd)
  * @param joinBuffer        join-buffer entries, keyed by (athleteId, windowEnd)
  * @param spatialWatermarks per-athlete spatial watermark
  * @param physioWatermarks  per-athlete physio watermark
  */
final case class WindowState(
  spatialAccs: Map[(String, Long), SpatialAccumulator],
  physioAccs: Map[(String, Long), PhysioAccumulator],
  joinBuffer: Map[(String, Long), JoinBufferEntry],
  spatialWatermarks: WatermarkState,
  physioWatermarks: WatermarkState
)

object WindowState:

  /** Empty state, before any event is processed.
    *
    * All maps empty, both watermark states empty. The first event (spatial
    * or physio) populates its corresponding accumulator and watermark.
    */
  val empty: WindowState = WindowState(
    spatialAccs       = Map.empty,
    physioAccs        = Map.empty,
    joinBuffer        = Map.empty,
    spatialWatermarks = WatermarkState.empty,
    physioWatermarks  = WatermarkState.empty
  )
