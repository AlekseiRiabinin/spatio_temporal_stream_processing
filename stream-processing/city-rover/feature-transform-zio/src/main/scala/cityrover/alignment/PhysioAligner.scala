package cityrover.alignment

import zio._

import cityrover.model.PhysioEvent
import cityrover.util.AlignmentConfig


/** Maps the physiological stream's session-relative timestamps to epoch-ms.
  *
  * The spatial stream (`rover-telemetry-protobuf`) carries real wall-clock
  * epoch-ms timestamps from the rover-simulator. The physiological stream
  * (`physio-telemetry-protobuf`) carries session-relative milliseconds
  * (`time_sec * 1000` from the Wrist PPG dataset).
  *
  * To join the two by event time, the physio `ts` must be mapped to the
  * same epoch-ms base. This aligner does that, using:
  *
  *   - `t0` from the shared `Ref` (set by `SpatialAligner` on the first
  *     spatial event — the anchor).
  *   - `sessionOffset(athleteId)` from `AlignmentConfig` (where each
  *     session sits on the shared timeline, in ms from `t0`).
  *
  * For each physio event:
  *
  *   ts_epoch_ms = t0 + sessionOffset(athleteId) + native_ts
  *
  * The event's `ts` field is replaced with the aligned value; all other
  * fields are unchanged.
  *
  * **Blocking behavior:** if `T0` isn't yet set (no spatial event has
  * arrived), the aligner **blocks** until `T0` becomes available. This is
  * the `t0Ref.get.repeatUntil(_.isDefined).flatten` pattern: the effect
  * suspends until `SpatialAligner` writes `T0`. In practice this is
  * rare — the simulator starts before the physio replay — but the design
  * handles the case without dropping physio events or failing the stream.
  *
  * **Unknown athleteId:** if an `athleteId` isn't in `sessionOffsets`,
  * its offset defaults to `0L` (the session is assumed to start at `T0`).
  * This is correct for single-session-per-athlete setups; for
  * multiple sessions, every athlete must have an explicit entry so the
  * sessions don't collide on the same window keys.
  *
  * @param t0Ref          shared `Ref` holding `T0` (written by SpatialAligner)
  * @param sessionOffsets athleteId → offset from `T0`, in milliseconds
  */
final class PhysioAligner(
  t0Ref: Ref[Option[Long]],
  sessionOffsets: Map[String, Long]
):

  /** Wait for `T0` to become available.
    *
    * `t0Ref.get.repeatUntil(_.isDefined)` suspends the effect until the
    * `Ref` contains `Some(...)`. The `.flatten` unwraps the
    * `Option[Long]` (the `repeatUntil` guard guarantees it's `Some`).
    *
    * The check is re-run every time the `Ref` changes (the `repeatUntil`
    * polling is backed by `Ref`'s internal signal, not busy-waiting), so
    * this is efficient — no CPU burn while waiting.
    */
  private def awaitT0: UIO[Long] =
    t0Ref.get.repeatUntil(_.isDefined).map(_.get)

  /** Map a physio event's session-relative `ts` to epoch-ms.
    *
    * Blocks until `T0` is set (by the spatial stream's first event).
    * Once `T0` is available, the alignment is applied per event:
    *
    *   alignedTs = T0 + sessionOffset(athleteId) + nativeTs
    *
    * The event's `ts` is replaced; all other fields pass through.
    */
  def align(event: PhysioEvent): UIO[PhysioEvent] =
    awaitT0.map { t0 =>
      val offset = sessionOffsets.getOrElse(event.athleteId, 0L)
      event.copy(ts = t0 + offset + event.ts)
    }

object PhysioAligner:

  /** Create a `PhysioAligner` from the shared `T0` Ref and the
    * alignment config.
    *
    * The `T0` Ref is the same instance passed to `SpatialAligner`; the
    * two aligners coordinate through it.
    */
  def make(
    t0Ref: Ref[Option[Long]],
    cfg: AlignmentConfig
  ): UIO[PhysioAligner] =
    ZIO.succeed(new PhysioAligner(t0Ref, cfg.sessionOffsets))
