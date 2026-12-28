package cityrover.window


/** The state of the two-stream window machine.
  *
  * With `groupByKey`, each athlete's fiber holds its own `WindowState`.
  *
  *   - `spatialAccs`: one `SpatialAccumulator` per `(athleteId, windowEnd)`.
  *     Small and roughly constant in size.
  *
  *   - `physioAccs`: one `PhysioAccumulator` per `(athleteId, windowEnd)`.
  *     Holds raw samples (about 30 KB for a full 5 s window at 256 Hz),
  *     so it dominates the state size.
  *
  *   - `spatialWatermarks`, `physioWatermarks`: one watermark per stream.
  *
  * **Firing:** the join watermark is `min(spatialWm, physioWm)`. Each side
  * stays in its accumulator map until the join watermark reaches the window
  * end. The window then fires if both sides are present; otherwise the
  * half window is discarded.
  *
  * **Checkpoint state:** the serialized `WindowState` is what the checkpoint
  * coordinator snapshots. Its size depends mainly on the number of open
  * physio windows.
  *
  * The case class is immutable: `EventTimeWindow` returns a new value on
  * every step.
  */
final case class WindowState(
  spatialAccs: Map[(String, Long), SpatialAccumulator],
  physioAccs: Map[(String, Long), PhysioAccumulator],
  spatialWatermarks: WatermarkState,
  physioWatermarks: WatermarkState
)

object WindowState:

  /** Empty state, before any event is processed. */
  val empty: WindowState = WindowState(
    spatialAccs       = Map.empty,
    physioAccs        = Map.empty,
    spatialWatermarks = WatermarkState.empty,
    physioWatermarks  = WatermarkState.empty
  )
