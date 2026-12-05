package cityrover.alignment

import zio._

import cityrover.model.TelemetryEvent


/** Captures `T0` from the first spatial event.
  *
  * The spatial stream's `ts` is already epoch-ms (real wall clock from
  * the rover-simulator). No transformation is needed — the aligner's
  * only job is to record the first event's `ts` as `T0`, the anchor for
  * the physio stream's alignment.
  *
  * `T0` is stored in a shared `Ref[Option[Long]]` so the `PhysioAligner`
  * can read it once the first spatial event has been processed. The
  * `PhysioAligner` blocks (or fails) until `T0` is set — physio events
  * that arrive before any spatial event are rare (the spatial stream
  * is usually first, since the simulator starts before the Wrist PPG
  * replay), but the design handles it.
  *
  * The aligner is a pure pass-through: `align(event)` returns the event
  * unchanged, plus the effect of setting `T0` on the first call. After
  * `T0` is set, subsequent calls are pure no-ops on the `Ref`.
  *
  * @param t0Ref the shared `Ref` that `T0` is written to
  */
final class SpatialAligner(t0Ref: Ref[Option[Long]]):

  /** Pass the spatial event through, recording `T0` on the first call.
    *
    * Returns the event unchanged (`ts` is already epoch-ms), after
    * storing the first event's `ts` in `t0Ref`. The `Ref` update is
    * idempotent — if `T0` is already set, the update is a no-op
    * (`orElse` keeps the existing value).
    */
  def align(event: TelemetryEvent): UIO[TelemetryEvent] =
    t0Ref
      .update(_.orElse(Some(event.ts)))
      .as(event)

object SpatialAligner:

  /** Create a `SpatialAligner` with a fresh `T0` Ref.
    *
    * The `Ref` is created once per pipeline instance (in `Main`) and
    * shared between the `SpatialAligner` and the `PhysioAligner`. This
    * factory is for the common case where `Main` creates both aligners
    * together.
    */
  def make: UIO[SpatialAligner] =
    Ref.make(Option.empty[Long]).map(new SpatialAligner(_))
