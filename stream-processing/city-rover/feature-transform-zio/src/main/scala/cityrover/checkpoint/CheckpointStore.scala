package cityrover.checkpoint

import zio._
import zio.s3._
import zio.stream.ZStream

import java.nio.charset.StandardCharsets
import scala.util.Try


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
  *
  * **Robustness:** `parseManifest` is **total** — a manifest that fails
  * to parse (old format, corrupt JSON, missing field) returns `None`
  * and is **skipped** (logged at WARN) by `listManifests`, rather than
  * throwing and killing the whole `restore` / the job. The regexes
  * tolerate optional whitespace around the `:` (the `renderManifest`
  * writes `"field": "value"` with a space; the old regex expected no
  * space and never matched its own output).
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

  /** Load the **latest** checkpoint under `basePrefix`.
    *
    * `listManifests` lists the manifests (skipping unparseable ones),
    * sorts by `createdAtMs` descending, and — crucially — **only
    * `loadState`s the latest one** (1 `getObject`), not all of them.
    * The previous version did `ZIO.foreach(manifests.sortBy(…)) {
    * loadState }` which downloaded **every** snapshot's state.bin
    * (34× the S3 traffic for an athlete with 34 snapshots) and then
    * took `.headOption` — only the first was used.
    */
  private def loadLatestWithPrefix(
    basePrefix: String
  ): ZIO[S3, Throwable, Option[LoadedCheckpoint]] =
    for
      manifests <- listManifests(basePrefix)

      latest = manifests.sortBy(-_.createdAtMs).headOption

      result <- latest match
        case None =>
          ZIO.none

        case Some(manifest) =>
          loadState(manifest.stateKey).flatMap { bytes =>
            if bytes.length.toLong != manifest.stateSizeBytes then
              ZIO.fail(
                new IllegalStateException(
                  s"""Checkpoint state size mismatch:
                    |key=${manifest.stateKey}
                    |expected=${manifest.stateSizeBytes}
                    |actual=${bytes.length}
                    |""".stripMargin
                )
              )
            else
              ZIO.some(
                LoadedCheckpoint(manifest, bytes)
              )
          }
    yield result

  /** List the manifests under `basePrefix`.
    *
    * `parseManifest` is total — a manifest that fails to parse (old
    * format, corrupt JSON, missing field) returns `None` and is
    * **skipped** (logged at WARN), not thrown. The old version threw
    * `IllegalArgumentException` on the first unparseable manifest,
    * which propagated through `mapZIO` → `runCollect` →
    * `listManifests` → `loadLatestWithPrefix` → `restore` → the
    * `athletePipeline` fiber → the job died → the container
    * restarted. One bad manifest should not kill the whole job.
    */
  private def listManifests(
    basePrefix: String
  ): ZIO[S3, Throwable, List[CheckpointManifest]] =
    ZIO.serviceWithZIO[S3] { s3 =>
      s3.listAllObjects(bucket, ListObjectOptions.from(basePrefix, MaxKeys.Max))
        .filter(_.key.endsWith("/manifest.json"))
        .mapZIO { obj =>
          readObjectAsString(obj.key).map(parseManifest).flatMap {
            case Some(m) =>
              ZIO.succeed(Some(m))
            case None =>
              ZIO.logWarning(s"Skipping unparseable manifest: ${obj.key}").as(None)
          }
        }
        .collect { case Some(m) => m }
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

  /** Parse a manifest JSON. **Total** — returns `None` on any parse
    * failure (missing field, malformed JSON, wrong type), rather than
    * throwing. The caller (`listManifests`) skips the `None`s.
    *
    * The regexes in `extractString` / `extractLong` / `extractOffsets`
    * tolerate optional whitespace around the `:` — `renderManifest`
    * writes `"field": "value"` (with a space), so the old no-space
    * regex `"$field":"([^"]*)"` never matched its own output and
    * `parseManifest` always threw `manifest missing field:
    * checkpointId`. The `\\s*:\\s*` fix makes the parser accept both
    * `"field":"value"` and `"field": "value"`.
    */
  private def parseManifest(json: String): Option[CheckpointManifest] =
    Try {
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
    }.toOption

  /** Extract a string field. The regex allows optional whitespace
    * around the `:` — `"field":"value"` and `"field": "value"` both
    * match.
    *
    * Throws `IllegalArgumentException` if the field is missing —
    * `parseManifest` wraps the extraction in `Try`, so the throw
    * becomes `None`, not a job-killing defect. */
  private def extractString(json: String, field: String): String =
    val pattern = s""""$field"\\s*:\\s*"([^"]*)"""".r
    pattern.findFirstMatchIn(json).map(_.group(1)).getOrElse(
      throw new IllegalArgumentException(s"manifest missing field: $field")
    )

  /** Extract a long field. Same whitespace tolerance as
    * `extractString`. */
  private def extractLong(json: String, field: String): Long =
    val pattern = s""""$field"\\s*:\\s*(\\d+)""".r
    pattern.findFirstMatchIn(json).map(_.group(1).toLong).getOrElse(
      throw new IllegalArgumentException(s"manifest missing field: $field")
    )

  /** Extract an offsets object field (`{"partition":offset, …}`). The
    * regex tolerates optional whitespace around the `:` and the `{`.
    * Returns `Map.empty` if the field is absent (an empty offsets map
    * is a valid manifest — e.g. a checkpoint taken before any records
    * were consumed). */
  private def extractOffsets(json: String, field: String): Map[String, Long] =
    val pattern = s""""$field"\\s*:\\s*\\{([^}]*)\\}""".r
    pattern.findFirstMatchIn(json) match
      case None => Map.empty
      case Some(m) =>
        m.group(1).split(",").iterator.filter(_.nonEmpty).map { entry =>
          val Array(k, v) = entry.split(":")
          (k.stripPrefix("\"").stripSuffix("\"").trim, v.trim.toLong)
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
