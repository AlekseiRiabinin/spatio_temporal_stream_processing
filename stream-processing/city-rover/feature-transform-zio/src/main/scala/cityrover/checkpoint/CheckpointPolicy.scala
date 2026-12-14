package cityrover.checkpoint

import zio._


/** The checkpoint scheduling policy.
  *
  * Decides **when** to snapshot each athlete's state. The coordinator
  * calls `nextInterval` after every snapshot (or every chunk) to get
  * the interval for the next snapshot for that athlete.
  *
  * **Two implementations:**
  *
  *   - `FixedInterval` — the baseline. Every athlete snapshots at the
  *     same constant interval. Matches Flink's fixed-interval
  *     checkpointing (the paper's comparison point).
  *
  *   - `Adaptive` (the paper's contribution, added later) — the
  *     interval is a function of the athlete's state size, event rate,
  *     and the configured recovery RTO. Hot/large athletes snapshot
  *     more often; cold/small athletes snapshot less often. The
  *     evaluation compares it to `FixedInterval` on snapshot overhead,
  *     recovery time, and end-to-end latency under checkpoint pressure.
  *
  * **Per-athlete, not global.** Each athlete's fiber calls
  * `nextInterval(athleteId, stateSize, eventRate)` with its own
  * arguments, so the policy can return different intervals for
  * different athletes. The fixed-interval policy ignores the arguments
  * (returns the same constant for everyone); the adaptive policy uses
  * them.
  */
trait CheckpointPolicy:

  /** The next snapshot interval for one athlete.
    *
    * Called by the coordinator after each snapshot (or each chunk, if
    * the policy wants finer-grained control). The caller passes the
    * athlete's current state size and event rate, which the adaptive
    * policy uses; the fixed-interval policy ignores them.
    *
    * @param athleteId       which athlete's fiber is asking
    * @param stateSizeBytes  the serialized `WindowState` size for that athlete
    * @param eventRatePerSec the athlete's recent event rate (events/sec)
    * @return how long to wait before the next snapshot for that athlete
    */
  def nextInterval(
    athleteId: String,
    stateSizeBytes: Long,
    eventRatePerSec: Double
  ): UIO[Duration]

object CheckpointPolicy:

  /** Fixed-interval policy — the baseline.
    *
    * Every athlete snapshots every `interval`. This matches Flink's
    * fixed-interval checkpointing: the same period, regardless of
    * state size, event rate, or load. The paper's evaluation compares
    * the adaptive policy against this.
    *
    * The `athleteId`, `stateSizeBytes`, and `eventRatePerSec` arguments
    * are ignored — the interval is constant. They're accepted because
    * the trait requires them (the adaptive policy uses them).
    *
    * @param interval the fixed snapshot interval
    */
  def fixed(interval: Duration): CheckpointPolicy =
    new CheckpointPolicy:
      override def nextInterval(
        athleteId: String,
        stateSizeBytes: Long,
        eventRatePerSec: Double
      ): UIO[Duration] =
        ZIO.succeed(interval)

  /** No-op policy — never snapshot.
    *
    * Useful for the "no checkpointing" baseline in the paper's
    * evaluation (the job runs without checkpointing, recovery is
    * replay-only). The coordinator calls `nextInterval` but the
    * interval is `Duration.Infinity`, so the `maybeSnapshot` check
    * `(now - last) >= interval` is never true.
    *
    * `Duration.Infinity` is a valid ZIO `Duration`; `toMillis` returns
    * `Long.MaxValue`, so the comparison never triggers.
    */
  val disabled: CheckpointPolicy =
    new CheckpointPolicy:
      override def nextInterval(
        athleteId: String,
        stateSizeBytes: Long,
        eventRatePerSec: Double
      ): UIO[Duration] =
        ZIO.succeed(Duration.Infinity)

  /** Adaptive policy — the paper's contribution (stub).
    *
    * The real adaptive policy observes:
    *
    *   - **state size** (`stateSizeBytes`): larger state → shorter
    *     interval (a large snapshot is expensive to lose; a large
    *     state grows faster under replay).
    *   - **event rate** (`eventRatePerSec`): higher rate → shorter
    *     interval (more events between snapshots means more replay on
    *     recovery).
    *   - **active entities** (the number of athletes in the job's
    *     state): more entities → shorter interval (more state to
    *     snapshot, more fibers affected by a global barrier).
    *   - **recovery RTO** (config): the maximum acceptable replay
    *     time. The interval is bounded so that
    *     `interval * eventRate <= RTO * replayRate` — the replay after
    *     a crash fits within the RTO.
    *
    * The formula (one of several possible):
    *
    * {{{
    * baseInterval = k1 * stateSizeBytes / (eventRatePerSec + 1)
    * rtoBound     = (rtoMs * replayRateEventsPerSec) / (eventRatePerSec + 1)
    * interval     = clamp(baseInterval, minInterval, rtoBound)
    * }}}
    *
    * where `k1` is a tuning constant, `minInterval` is the floor
    * (avoid snapshot storms), and `rtoBound` is the RTO constraint.
    *
    * **This is a stub.** The adaptive policy is the paper's
    * contribution; it lands after the fixed-interval mechanism is
    * verified end-to-end. The stub returns a constant so the
    * coordinator's per-athlete `nextInterval` call compiles and runs
    * while the real policy is being developed.
    *
    * @param fixedInterval the constant interval for now (replaced by
    *                      the real computation when the adaptive
    *                      policy lands)
    */
  def adaptive(fixedInterval: Duration): CheckpointPolicy =
    new CheckpointPolicy:
      override def nextInterval(
        athleteId: String,
        stateSizeBytes: Long,
        eventRatePerSec: Double
      ): UIO[Duration] =
        // Stub: return the fixed interval. The real adaptive policy
        // will replace this with the formula above (state size, event
        // rate, active entities, RTO).
        ZIO.succeed(fixedInterval)
