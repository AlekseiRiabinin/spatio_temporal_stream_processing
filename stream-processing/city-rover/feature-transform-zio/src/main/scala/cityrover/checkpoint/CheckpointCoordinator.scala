package cityrover.checkpoint

import zio._
import zio.s3.S3

import cityrover.window.WindowState


/** Per-athlete checkpoint coordination for the fiber-per-key pipeline.
  *
  * Each athlete's `athletePipeline` (in `Main.scala`) runs on its own
  * fiber, with its own `WindowState` (spatial accumulators, physio
  * accumulators, join buffer, two watermarks). The coordinator gives
  * each fiber its own snapshot lifecycle:
  *
  *   - `snapshot(athleteId, state, spatialOffsets, physioOffsets)`
  *     serializes **that athlete's** state and writes it to the store
  *     under `<prefix>/<athleteId>/<checkpointId>/`. No other athlete's
  *     state is read or written. A slow snapshot for athlete A does not
  *     block athlete B's fiber.
  *
  *   - `restore(athleteId)` loads **that athlete's** latest snapshot
  *     (if any) and returns its state + offsets. On startup, each
  *     athlete's fiber restores its own state independently.
  *
  * **Why per-athlete and not whole-state.** The whole-state coordinator
  * snapshots the union of all athletes' states, which requires pausing
  * every fiber while the union is read (a global barrier — exactly what
  * Flink's checkpointing does). The per-athlete coordinator avoids the
  * barrier: each fiber snapshots its own state on its own schedule, and
  * a snapshot for one athlete doesn't affect the others. That's the
  * paper's contribution.
  *
  * **Offset capture.** Each athlete's offsets are the Kafka offsets of
  * the records that athlete's fiber has consumed. The pipeline tracks
  * them per-athlete (a `Ref[Map[athleteId, Offsets]]` updated by each
  * fiber on chunk commit). The coordinator reads that athlete's entry
  * at snapshot time.
  *
  * **The S3 client.** `snapshot` and `restore` require `S3` in the ZIO
  * environment. The `S3` client (and its Netty event loop) is a
  * long-lived singleton provided once at the top of the job (`Main`'s
  * `provideLayer`), so all 19 athletes' fibers share the one client —
  * no per-fiber S3 client construction, no premature close. Building
  * the `S3` client inside `CheckpointStore.layer` (per-call / per-fiber)
  * was the cause of the `event executor terminated` crash: multiple
  * clients sharing a Netty `EventLoopGroup`, one closing → all in-flight
  * `listObjects` fail.
  *
  * **Consistency.** The state and the offsets are captured in the same
  * `mapChunksZIO` (after the chunk's commit), so the snapshot is
  * consistent: the state is the accumulators as of those offsets.
  */
final class CheckpointCoordinator(
  store: CheckpointStore,
  policy: CheckpointPolicy,
  jobVersion: String,
  offsetsRef: Ref[Map[String, CheckpointCoordinator.Offsets]]
):

  /** Snapshot one athlete's state.
    *
    * Called by the athlete's fiber (in `athletePipeline`'s
    * `mapChunksZIO`) after the chunk's produce and commit, when the
    * policy says a snapshot is due for that athlete.
    *
    * The state and the offsets are captured at the same point in the
    * fiber's processing: `state` is the `WindowState` after the chunk,
    * `offsets` is the fiber's current offsets. Both go into the
    * manifest, so restore seeks the fiber's consumer to the right
    * position.
    *
    * Requires `S3` in the environment (the store's `saveForAthlete`
    * calls the S3 client). The `S3` is provided once at the top level.
    *
    * Returns the manifest (for logging / metrics).
    */
  def snapshot(
    athleteId: String,
    state: WindowState,
    offsets: CheckpointCoordinator.Offsets
  ): ZIO[S3, Throwable, CheckpointManifest] =
    for
      bytes    <- WindowStateCodec.encode(state)
      cpId      = generateCheckpointId(athleteId)
      manifest <- store.saveForAthlete(
                    athleteId      = athleteId,
                    checkpointId   = cpId,
                    stateBytes     = bytes,
                    spatialOffsets = offsets.spatial,
                    physioOffsets  = offsets.physio,
                    jobVersion     = jobVersion
                  )
    yield manifest

  /** Restore one athlete's latest snapshot, if any.
    *
    * Called by the athlete's fiber at startup (before the fiber
    * processes its first event). Returns `Some((state, offsets))` if
    * that athlete has a prior snapshot, `None` otherwise. Each athlete
    * restores independently — one athlete's slow restore doesn't block
    * another's fiber.
    *
    * Requires `S3` in the environment (the store's `loadLatestForAthlete`
    * calls the S3 client). The `S3` is provided once at the top level.
    */
  def restore(
    athleteId: String
  ): ZIO[S3, Throwable, Option[(WindowState, CheckpointCoordinator.Offsets)]] =
    for
      loaded <- store.loadLatestForAthlete(athleteId)
      result <- loaded match
                  case None =>
                    ZIO.none
                  case Some(lc) =>
                    for
                      state   <- WindowStateCodec.decode(lc.stateBytes)
                      offsets  = CheckpointCoordinator.Offsets(
                                   spatial = lc.manifest.spatialOffsets,
                                   physio  = lc.manifest.physioOffsets
                                 )
                      _       <- ZIO.logInfo(
                                   s"Restored checkpoint for $athleteId " +
                                   s"(${lc.manifest.checkpointId}, " +
                                   s"${lc.manifest.stateSizeBytes} bytes)"
                                 )
                    yield Some((state, offsets))
    yield result

  /** The next snapshot interval for one athlete, from the policy.
    *
    * The policy observes that athlete's state size, event rate, and
    * the configured recovery RTO, and returns the next interval. The
    * fixed-interval policy returns a constant; the adaptive policy
    * recomputes per athlete.
    *
    * **Why per-athlete.** Different athletes have different state
    * sizes (a running session's physio accumulator may be larger than
    * a walking one) and different event rates. The adaptive policy can
    * snapshot hot/large athletes more often and cold/small athletes
    * less often — per-athlete interval, not a global one.
    */
  def nextInterval(
    athleteId: String,
    stateSizeBytes: Long,
    eventRatePerSec: Double
  ): UIO[Duration] =
    policy.nextInterval(athleteId, stateSizeBytes, eventRatePerSec)

  /** Update the tracked offsets for one athlete.
    *
    * Called by the athlete's fiber (in `athletePipeline`'s
    * `mapChunksZIO`, after the chunk's commit) to record the offsets
    * the fiber has consumed. The coordinator reads the current entry
    * when the fiber calls `snapshot`.
    *
    * The update is a `Ref.update` — atomic, no lock, no contention
    * with other athletes' fibers (each fiber updates its own key).
    */
  def updateOffsets(
    athleteId: String,
    offsets: CheckpointCoordinator.Offsets
  ): UIO[Unit] =
    offsetsRef.update(_.updated(athleteId, offsets))

  /** The currently tracked offsets for one athlete. */
  def currentOffsets(
    athleteId: String
  ): UIO[CheckpointCoordinator.Offsets] =
    offsetsRef.get.map(_.getOrElse(athleteId, CheckpointCoordinator.Offsets.empty))

  private def generateCheckpointId(athleteId: String): String =
    val ts   = java.lang.System.currentTimeMillis()
    val rand = scala.util.Random.alphanumeric.take(8).mkString
    s"$ts-$rand"


object CheckpointCoordinator:

  /** The Kafka offsets for one athlete, per stream.
    *
    * `spatial` and `physio` are maps of partition → offset. For a
    * given athlete, both streams' records land on the partitions that
    * the producer's key hashing assigns to that athlete's `athleteId`
    * — usually one partition per topic for that athlete (the producer
    * keys by `athleteId`, so all of that athlete's records go to the
    * same partition). The maps are `partition → offset` for
    * generality; for a single-athlete-per-partition setup, each map
    * has one entry.
    */
  final case class Offsets(
    spatial: Map[String, Long],
    physio: Map[String, Long]
  )

  object Offsets:
    val empty: Offsets = Offsets(Map.empty, Map.empty)

  /** Create the shared offsets `Ref` — `Map[athleteId, Offsets]`.
    *
    * Each athlete's fiber updates its own entry (`updateOffsets`); the
    * coordinator reads the current entry at snapshot time. The `Ref`
    * is shared across all fibers, but each fiber touches only its own
    * key, so there's no lock contention.
    */
  def makeOffsetsRef: UIO[Ref[Map[String, Offsets]]] =
    Ref.make(Map.empty[String, Offsets])

  /** Build the coordinator, creating the offsets `Ref` internally.
    *
    * Cleaner than the constructor with an `Unsafe.unsafe` for the
    * `Ref.make` — `make` returns a `ZIO`, so `Main` can `flatMap` it
    * into the `run` for-comprehension.
    */
  def make(
    store: CheckpointStore,
    policy: CheckpointPolicy,
    jobVersion: String
  ): UIO[(CheckpointCoordinator, Ref[Map[String, Offsets]])] =
    for
      offsetsRef <- makeOffsetsRef
      coordinator = new CheckpointCoordinator(store, policy, jobVersion, offsetsRef)
    yield (coordinator, offsetsRef)
