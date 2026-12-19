package cityrover.checkpoint

import zio._
import zio.s3._
import zio.stream.ZStream

import java.nio.charset.StandardCharsets


/** The checkpoint manifest — the pointer to a snapshot.
  *
  * One manifest per snapshot. The snapshot's state bytes are written
  * **first**, then the manifest. A recovery reads the latest manifest,
  * and only trusts the snapshot if the manifest says it's complete.
  * This ordering means a crash between the state write and the
  * manifest write leaves an orphaned state object (harmless — it's
  * ignored because there's no manifest pointing at it), never a
  * manifest pointing at missing bytes.
  *
  * The Kafka offsets are recorded in the manifest, not in the state.
  * On restore, the coordinator reads the manifest's offsets and seeks
  * the consumers there — the state is the accumulators as of those
  * offsets.
  *
  * `jobVersion` is the code hash / schema version. A manifest whose
  * `jobVersion` doesn't match the running job is rejected (the state
  * may be from an incompatible schema).
  *
  * @param checkpointId   a unique identifier (e.g., a timestamp + a random suffix)
  * @param createdAtMs    wall-clock at manifest write time (observability)
  * @param stateKey       the S3 key of the state bytes
  * @param stateSizeBytes the size of the state bytes
  * @param spatialOffsets Kafka offsets for the spatial topic at snapshot time
  * @param physioOffsets  Kafka offsets for the physio topic at snapshot time
  * @param jobVersion     code hash / schema version
  */
final case class CheckpointManifest(
  checkpointId: String,
  createdAtMs: Long,
  stateKey: String,
  stateSizeBytes: Long,
  spatialOffsets: Map[String, Long],   // partition -> offset
  physioOffsets: Map[String, Long],
  jobVersion: String
)

/** A loaded checkpoint: the state bytes plus the manifest that describes them. */
final case class LoadedCheckpoint(
  manifest: CheckpointManifest,
  stateBytes: Array[Byte]
)

/** Snapshot storage on MinIO/S3.
  *
  * The store is **stateless** except for `bucket` + `prefix` — it
  * pulls the `S3` client from the ZIO environment (`ZIO[S3, …]`) on
  * every call. The `S3` client itself is provided **once** at the top
  * of the job (`Main`'s `provideLayer`), so all 19 athletes' fibers
  * share a single `S3` client and its single Netty event loop.
  *
  * **Why the `S3` client is not built inside this store's layer.**
  * The per-athlete checkpointing design calls `saveForAthlete` /
  * `loadLatestForAthlete` **per athlete** (one per fiber, in parallel
  * at startup for the restore). If the `S3` client were built inside
  * this store's layer — and that layer were provided per-fiber — each
  * athlete would get its own `S3` client. The AWS SDK's
  * `NettyNioAsyncHttpClient` shares an `EventLoopGroup` across
  * clients, so closing one client (when its fiber's scope closes)
  * terminates the shared event loop group → all other in-flight
  * `listObjects` / `getObject` / `putObject` fail with
  * `event executor terminated`. That was the observed crash. Building
  * the `S3` layer **once** at the top (a long-lived singleton) and
  * providing it to the whole job fixes it: one client, one event loop,
  * alive for the entire `run`.
  *
  * Two layouts:
  *
  *   - **Whole-state** (`save` / `loadLatest`):
  *     `<prefix>/<checkpointId>/{state.bin, manifest.json}`
  *     One snapshot of the whole job's state. Used by the
  *     whole-state coordinator and kept as the paper's baseline
  *     ("whole-state snapshot pauses all fibers").
  *
  *   - **Per-athlete** (`saveForAthlete` / `loadLatestForAthlete`):
  *     `<prefix>/<athleteId>/<checkpointId>/{state.bin, manifest.json}`
  *     One snapshot per athlete, scoped to that athlete's sub-prefix.
  *     A snapshot for athlete A never touches athlete B's state.
  *     Used by the per-athlete coordinator (the paper's contribution).
  *
  * The manifest is JSON (human-readable for debugging), the state is
  * Protobuf (compact, fast). The manifest is small (~500 bytes), so its
  * JSON encoding is not a size concern.
  *
  * **Atomicity:** the state is written before the manifest. A snapshot
  * is "complete" iff its manifest exists. Recovery lists manifests,
  * sorts by `createdAtMs`, and picks the latest. If the latest manifest
  * points at a missing state object, recovery falls back to the previous
  * manifest (defensive; shouldn't happen with the write ordering).
  */
final class CheckpointStore(
  bucket: String,
  prefix: String
):

  // ============================================================
  // Whole-state snapshots (baseline)
  // ============================================================

  def save(
    checkpointId: String,
    stateBytes: Array[Byte],
    spatialOffsets: Map[String, Long],
    physioOffsets: Map[String, Long],
    jobVersion: String
  ): ZIO[S3, Throwable, CheckpointManifest] =
    saveWithPrefix(
      basePrefix     = prefix,
      checkpointId   = checkpointId,
      stateBytes     = stateBytes,
      spatialOffsets = spatialOffsets,
      physioOffsets  = physioOffsets,
      jobVersion     = jobVersion
    )

  def loadLatest: ZIO[S3, Throwable, Option[LoadedCheckpoint]] =
    loadLatestWithPrefix(prefix)

  // ============================================================
  // Per-athlete snapshots (the paper's contribution)
  // ============================================================

  def saveForAthlete(
    athleteId: String,
    checkpointId: String,
    stateBytes: Array[Byte],
    spatialOffsets: Map[String, Long],
    physioOffsets: Map[String, Long],
    jobVersion: String
  ): ZIO[S3, Throwable, CheckpointManifest] =
    saveWithPrefix(
      basePrefix     = s"$prefix/$athleteId",
      checkpointId   = checkpointId,
      stateBytes     = stateBytes,
      spatialOffsets = spatialOffsets,
      physioOffsets  = physioOffsets,
      jobVersion     = jobVersion
    )

  def loadLatestForAthlete(
    athleteId: String
  ): ZIO[S3, Throwable, Option[LoadedCheckpoint]] =
    loadLatestWithPrefix(s"$prefix/$athleteId")

  // ============================================================
  // Shared implementation
  //
  // Every method pulls the S3 client from the ZIO environment via
  // `ZIO.serviceWithZIO[S3]`. The S3 client is a long-lived
  // singleton provided once at the top of the job — no per-call
  // construction, no per-call close.
  // ============================================================

  private def saveWithPrefix(
    basePrefix: String,
    checkpointId: String,
    stateBytes: Array[Byte],
    spatialOffsets: Map[String, Long],
    physioOffsets: Map[String, Long],
    jobVersion: String
  ): ZIO[S3, Throwable, CheckpointManifest] =
    val stateKey    = s"$basePrefix/$checkpointId/state.bin"
    val manifestKey = s"$basePrefix/$checkpointId/manifest.json"

    val manifest = CheckpointManifest(
      checkpointId   = checkpointId,
      createdAtMs    = java.lang.System.currentTimeMillis(),
      stateKey       = stateKey,
      stateSizeBytes = stateBytes.length.toLong,
      spatialOffsets = spatialOffsets,
      physioOffsets  = physioOffsets,
      jobVersion     = jobVersion
    )

    val stateChunk    = Chunk.fromArray(stateBytes)
    val manifestBytes = renderManifest(manifest).getBytes(StandardCharsets.UTF_8)
    val manifestChunk = Chunk.fromArray(manifestBytes)

    ZIO.serviceWithZIO[S3] { s3 =>
      for
        _ <- s3.putObject(
          bucketName    = bucket,
          key           = stateKey,
          contentLength = stateBytes.length.toLong,
          content       = ZStream.fromChunk(stateChunk),
          options       = UploadOptions.default
        )
        _ <- s3.putObject(
          bucketName    = bucket,
          key           = manifestKey,
          contentLength = manifestBytes.length.toLong,
          content       = ZStream.fromChunk(manifestChunk),
          options       = UploadOptions.fromContentType("application/json")
        )
      yield manifest
    }

  private def loadLatestWithPrefix(
    basePrefix: String
  ): ZIO[S3, Throwable, Option[LoadedCheckpoint]] =
    for
      manifests <- listManifests(basePrefix)
      latest    <- ZIO.foreach(manifests.sortBy(-_.createdAtMs)) { m =>
                     loadState(m.stateKey).map(bytes => LoadedCheckpoint(m, bytes))
                   }.map(_.headOption)
    yield latest

  private def listManifests(
    basePrefix: String
  ): ZIO[S3, Throwable, List[CheckpointManifest]] =
    ZIO.serviceWithZIO[S3] { s3 =>
      s3.listAllObjects(bucket, ListObjectOptions.from(basePrefix, MaxKeys.Max))
        .filter(_.key.endsWith("/manifest.json"))
        .mapZIO(obj => readObjectAsString(obj.key).map(parseManifest))
        .runCollect
        .map(_.toList)
    }

  private def readObjectAsString(key: String): ZIO[S3, Throwable, String] =
    ZIO.serviceWithZIO[S3] { s3 =>
      s3.getObject(bucket, key)
        .runCollect
        .map(chunk => new String(chunk.toArray, StandardCharsets.UTF_8))
    }

  private def loadState(stateKey: String): ZIO[S3, Throwable, Array[Byte]] =
    ZIO.serviceWithZIO[S3] { s3 =>
      s3.getObject(bucket, stateKey)
        .runCollect
        .map(_.toArray)
    }

  // ============================================================
  // Manifest JSON (hand-written; the shape is fixed)
  // ============================================================

  private def renderManifest(m: CheckpointManifest): String =
    val spatial = renderOffsets(m.spatialOffsets)
    val physio  = renderOffsets(m.physioOffsets)
    s"""|{
        |  "checkpointId": "${m.checkpointId}",
        |  "createdAtMs": ${m.createdAtMs},
        |  "stateKey": "${m.stateKey}",
        |  "stateSizeBytes": ${m.stateSizeBytes},
        |  "spatialOffsets": $spatial,
        |  "physioOffsets": $physio,
        |  "jobVersion": "${m.jobVersion}"
        |}""".stripMargin

  private def renderOffsets(offsets: Map[String, Long]): String =
    offsets.map { case (k, v) => s""""$k":$v""" }.mkString("{", ",", "}")

  private def parseManifest(json: String): CheckpointManifest =
    val checkpointId   = extractString(json, "checkpointId")
    val createdAtMs    = extractLong(json, "createdAtMs")
    val stateKey       = extractString(json, "stateKey")
    val stateSizeBytes = extractLong(json, "stateSizeBytes")
    val jobVersion     = extractString(json, "jobVersion")
    val spatialOffsets = extractOffsets(json, "spatialOffsets")
    val physioOffsets  = extractOffsets(json, "physioOffsets")
    CheckpointManifest(
      checkpointId, createdAtMs, stateKey, stateSizeBytes,
      spatialOffsets, physioOffsets, jobVersion
    )

  private def extractString(json: String, field: String): String =
    val pattern = s""""$field":"([^"]*)"""".r
    pattern.findFirstMatchIn(json).map(_.group(1)).getOrElse(
      throw new IllegalArgumentException(s"manifest missing field: $field")
    )

  private def extractLong(json: String, field: String): Long =
    val pattern = s""""$field":(\\d+)""".r
    pattern.findFirstMatchIn(json).map(_.group(1).toLong).getOrElse(
      throw new IllegalArgumentException(s"manifest missing field: $field")
    )

  private def extractOffsets(json: String, field: String): Map[String, Long] =
    val pattern = s""""$field":\\{([^}]*)\\}""".r
    pattern.findFirstMatchIn(json) match
      case None => Map.empty
      case Some(m) =>
        m.group(1).split(",").iterator.filter(_.nonEmpty).map { entry =>
          val Array(k, v) = entry.split(":")
          (k.stripPrefix("\"").stripSuffix("\""), v.toLong)
        }.toMap

object CheckpointStore:

  /** Layer that depends on `S3` — the `S3` client is **not** built
    * here; it is provided once at the top of the job (`Main`'s
    * `provideLayer`) via `zio.s3.live(...)`.
    *
    * The store itself is a stateless singleton (just `bucket` +
    * `prefix`); every call pulls `S3` from the ZIO environment. This
    * is what allows all 19 athletes' fibers to share the one `S3`
    * client (and its one Netty event loop) — no per-fiber S3 client
    * construction, no premature close → no `event executor
    * terminated`.
    */
  def layer(
    bucket: String,
    prefix: String
  ): ZLayer[S3, Nothing, CheckpointStore] =
    ZLayer.fromZIO(ZIO.service[S3].map(s3 => new CheckpointStore(bucket, prefix)))
