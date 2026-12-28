package cityrover.checkpoint

import java.util.UUID

import zio._
import zio.s3.S3

import cityrover.window.WindowState


/** Per-athlete checkpoint coordination for the fiber-per-key pipeline.
  *
  * Each athlete's athletePipeline runs on its own fiber, with its own
  * WindowState. The coordinator gives each fiber its own snapshot lifecycle.
  *
  * Checkpoints are stored under:
  *   <prefix>/<athleteId>/<checkpointId>/
  *
  * Each fiber snapshots its own state independently, without a global barrier.
  *
  * The offsets are next offsets to consume. They are stored in the checkpoint
  * manifest alongside the corresponding state.
  *
  * On recovery, the pipeline restores the state and replays Kafka records,
  * filtering records whose offsets are already covered by the checkpoint.
  */
final class CheckpointCoordinator(
  store: CheckpointStore,
  policy: CheckpointPolicy,
  jobVersion: String,
  offsetsRef: Ref[Map[String, CheckpointCoordinator.Offsets]]
):

  /** Generate a unique checkpoint ID.
    *
    * The athlete ID is already part of the S3 object path, so the ID itself
    * only needs a timestamp and UUID.
    */
  private def generateCheckpointId(athleteId: String): String =
    s"${java.lang.System.currentTimeMillis()}-${UUID.randomUUID()}"

  /** Snapshot one athlete's state and offsets.
    *
    * State is serialized and validated before it is written.
    * The store writes state.bin before manifest.json.
    */
  def snapshot(
    athleteId: String,
    state: WindowState,
    offsets: CheckpointCoordinator.Offsets
  ): ZIO[S3, Throwable, CheckpointManifest] =
    for
      bytes <- WindowStateCodec.encode(state)
      _     <- WindowStateCodec.decode(bytes)
      cpId   = generateCheckpointId(athleteId)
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
    * Returns the restored WindowState and its next Kafka offsets.
    * The caller is responsible for filtering replayed records using
    * the returned offsets.
    */
  def restore(
    athleteId: String
  ): ZIO[S3, Throwable, Option[(WindowState, CheckpointCoordinator.Offsets)]] =
    for
      loaded <- store.loadLatestForAthlete(athleteId)

      result <- loaded match
        case None =>
          ZIO.logInfo(s"No checkpoint found for athlete=$athleteId") *>
            ZIO.none

        case Some(lc) if lc.manifest.jobVersion != jobVersion =>
          ZIO.logWarning(
            s"Skipping incompatible checkpoint: " +
            s"athlete=$athleteId, " +
            s"checkpoint=${lc.manifest.checkpointId}, " +
            s"storedVersion=${lc.manifest.jobVersion}, " +
            s"currentVersion=$jobVersion"
          ) *> ZIO.none

        case Some(lc)
            if lc.stateBytes.length.toLong != lc.manifest.stateSizeBytes =>
          ZIO.fail(
            new IllegalStateException(
              s"Checkpoint size mismatch: " +
              s"athlete=$athleteId, " +
              s"checkpoint=${lc.manifest.checkpointId}, " +
              s"expected=${lc.manifest.stateSizeBytes}, " +
              s"actual=${lc.stateBytes.length}"
            )
          )

        case Some(lc) =>
          for
            state <- WindowStateCodec.decode(lc.stateBytes)

            offsets = CheckpointCoordinator.Offsets(
              spatial = lc.manifest.spatialOffsets,
              physio  = lc.manifest.physioOffsets
            )

            _ <- ZIO.logInfo(
              s"Restored checkpoint for $athleteId " +
              s"(${lc.manifest.checkpointId}, " +
              s"${lc.manifest.stateSizeBytes} bytes)"
            )
          yield Some((state, offsets))

    yield result

  /** Get the next snapshot interval for one athlete. */
  def nextInterval(
    athleteId: String,
    stateSizeBytes: Long,
    eventRatePerSec: Double
  ): UIO[Duration] =
    policy.nextInterval(athleteId, stateSizeBytes, eventRatePerSec)

  /** Merge newly processed offsets into the athlete's accumulated offsets.
    *
    * Values are next offsets to consume, not last processed offsets.
    * Taking the maximum prevents a later chunk from moving an offset
    * backwards.
    */
  def updateOffsets(
    athleteId: String,
    offsets: CheckpointCoordinator.Offsets
  ): UIO[Unit] =
    offsetsRef.update { current =>
      val previous =
        current.getOrElse(athleteId, CheckpointCoordinator.Offsets.empty)

      def merge(
        oldOffsets: Map[String, Long],
        newOffsets: Map[String, Long]
      ): Map[String, Long] =
        (oldOffsets.keySet ++ newOffsets.keySet).iterator.map { partition =>
          partition -> math.max(
            oldOffsets.getOrElse(partition, 0L),
            newOffsets.getOrElse(partition, 0L)
          )
        }.toMap

      current.updated(
        athleteId,
        CheckpointCoordinator.Offsets(
          spatial = merge(previous.spatial, offsets.spatial),
          physio  = merge(previous.physio, offsets.physio)
        )
      )
    }

  /** Get the currently accumulated offsets for one athlete. */
  def currentOffsets(
    athleteId: String
  ): UIO[CheckpointCoordinator.Offsets] =
    offsetsRef.get.map { current =>
      current.getOrElse(
        athleteId,
        CheckpointCoordinator.Offsets.empty
      )
    }


object CheckpointCoordinator:

  /** Kafka offsets for one athlete, per input stream.
    *
    * Each map contains partition -> next offset to consume.
    */
  final case class Offsets(
    spatial: Map[String, Long],
    physio: Map[String, Long]
  )

  object Offsets:
    val empty: Offsets = Offsets(Map.empty, Map.empty)

  /** Create the shared offsets Ref. */
  def makeOffsetsRef: UIO[Ref[Map[String, Offsets]]] =
    Ref.make(Map.empty[String, Offsets])

  /** Build the coordinator and its shared offsets Ref. */
  def make(
    store: CheckpointStore,
    policy: CheckpointPolicy,
    jobVersion: String
  ): UIO[(CheckpointCoordinator, Ref[Map[String, Offsets]])] =
    for
      offsetsRef <- makeOffsetsRef
      coordinator =
        new CheckpointCoordinator(store, policy, jobVersion, offsetsRef)
    yield (coordinator, offsetsRef)
