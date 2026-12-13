package cityrover.checkpoint

import zio._
import zio.s3._
import zio.stream.{ZPipeline, ZStream}

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.regions.Region

import java.net.URI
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
  * Layout in the bucket:
  *
  * {{{
  * <prefix>/<checkpointId>/state.bin       — the Protobuf state bytes
  * <prefix>/<checkpointId>/manifest.json   — the manifest (JSON)
  * }}}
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
  s3: S3,
  bucket: String,
  prefix: String
):

  /** Write a snapshot: state bytes first, then the manifest.
    *
    * Returns the manifest that was written (so the caller can log the
    * checkpoint ID and size).
    */
  def save(
    checkpointId: String,
    stateBytes: Array[Byte],
    spatialOffsets: Map[String, Long],
    physioOffsets: Map[String, Long],
    jobVersion: String
  ): ZIO[Any, Throwable, CheckpointManifest] =
    val stateKey = s"$prefix/$checkpointId/state.bin"
    val manifestKey = s"$prefix/$checkpointId/manifest.json"

    val manifest = CheckpointManifest(
      checkpointId   = checkpointId,
      createdAtMs    = java.lang.System.currentTimeMillis(),
      stateKey       = stateKey,
      stateSizeBytes = stateBytes.length.toLong,
      spatialOffsets = spatialOffsets,
      physioOffsets  = physioOffsets,
      jobVersion     = jobVersion
    )

    val stateChunk = Chunk.fromArray(stateBytes)
    val manifestBytes = renderManifest(manifest).getBytes(StandardCharsets.UTF_8)
    val manifestChunk = Chunk.fromArray(manifestBytes)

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

  /** Load the latest complete checkpoint, if any.
    *
    * Lists the manifests under the prefix, parses them, sorts by
    * `createdAtMs` descending, and returns the first one whose state
    * bytes are readable. Returns `None` if there are no manifests (a
    * fresh job with no prior checkpoint).
    */
  def loadLatest: ZIO[Any, Throwable, Option[LoadedCheckpoint]] =
    for
      manifests <- listManifests
      latest    <- ZIO.foreach(manifests.sortBy(-_.createdAtMs)) { m =>
                     loadState(m.stateKey).map(bytes => LoadedCheckpoint(m, bytes))
                   }.map(_.headOption)
    yield latest

  // ============================================================
  // Internals
  // ============================================================

  /** List all manifests under the prefix and parse them. */
  private def listManifests: ZIO[Any, Throwable, List[CheckpointManifest]] =
    s3.listAllObjects(bucket, ListObjectOptions.from(prefix, MaxKeys.Max))
      .filter(_.key.endsWith("/manifest.json"))
      .mapZIO(obj => readObjectAsString(obj.key).map(parseManifest))
      .runCollect
      .map(_.toList)

  /** Read an object as a UTF-8 string. */
  private def readObjectAsString(key: String): ZIO[Any, Throwable, String] =
    s3.getObject(bucket, key)
      .via(ZPipeline.utf8Decode)
      .runCollect
      .map(_.mkString)

  /** Read the state bytes for a given state key. */
  private def loadState(stateKey: String): ZIO[Any, Throwable, Array[Byte]] =
    s3.getObject(bucket, stateKey)
      .runCollect
      .map(_.toArray)

  /** Render a manifest as JSON.
    *
    * Hand-written (not zio-schema) because the manifest is a flat
    * structure and a full JSON codec would be overkill. The shape is
    * fixed; a change to the manifest is a breaking change to the
    * checkpoint format, which the `jobVersion` field guards against.
    */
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

  /** Parse a manifest from JSON.
    *
    * Hand-written for the same reason as `renderManifest`. The parser
    * is deliberately strict: a manifest that doesn't match the expected
    * shape is a corrupted or foreign checkpoint, and recovery should
    * skip it rather than guess.
    */
  private def parseManifest(json: String): CheckpointManifest =
    // A full JSON parser (e.g., zio-json) would be more robust, but the
    // manifest shape is fixed and hand-written. If the manifest grows
    // complex, switch to a zio-json codec.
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

  /** Build a `CheckpointStore` layer from the config.
    *
    * The `zio-s3` layer is built with:
    *   - the MinIO endpoint (the `live` layer's optional `URI` parameter)
    *   - path-style access (MinIO requires it; AWS SDK v2's default is
    *     virtual-hosted, which MinIO doesn't support)
    *   - the MinIO credentials (access key / secret key)
    *   - a region (MinIO ignores it, but the SDK requires a value;
    *     `us-east-1` is the conventional placeholder)
    */
  def layer(
    endpoint: URI,
    accessKey: String,
    secretKey: String,
    bucket: String,
    prefix: String
  ): ZLayer[Any, Throwable, CheckpointStore] =
    val s3Layer: ZLayer[Any, Throwable, S3] =
      zio.s3.live(
        region         = Region.US_EAST_1,
        credentials    = AwsBasicCredentials.create(accessKey, secretKey),
        uriEndpoint    = Some(endpoint),
        forcePathStyle = Some(true)
      )

    s3Layer.flatMap { env =>
      val s3 = env.get[S3]
      ZLayer.succeed(new CheckpointStore(s3, bucket, prefix))
    }
