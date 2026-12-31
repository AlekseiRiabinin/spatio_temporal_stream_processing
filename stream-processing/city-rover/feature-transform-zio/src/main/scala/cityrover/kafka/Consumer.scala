package cityrover.kafka

import zio._
import zio.kafka.consumer.{
  CommittableRecord,
  Consumer,
  ConsumerSettings,
  Offset,
  Subscription
}
import zio.kafka.serde.Serde
import zio.stream.ZStream

import cityrover.model.{PhysioEvent, SpatialEvent}
import cityrover.telemetry.{PhysioTelemetry, SpatialTelemetry}
import cityrover.util.AppConfig


/** A raw spatial event paired with the timing context needed for
  * latency metrics.
  *
  * ZIO counterpart of the Flink `StampedRecord[SpatialEvent]`:
  *   - `t1Ms`   : Kafka broker timestamp (ms since epoch). May be -1 if
  *                the broker doesn't set one; metrics that need it are
  *                skipped when t1Ms < 0.
  *   - `tSrcMs` : wall clock at the source boundary (when the record
  *                left the consumer), in ms since epoch.
  */
final case class StampedSpatialEvent(
  event: SpatialEvent,
  t1Ms: Long,
  tSrcMs: Long
)

/** A raw physio event paired with the same timing context.
  *
  * The physio `event.ts` is **session-relative ms**, not epoch-ms.
  * Alignment to the shared epoch-ms timeline happens in `Main`, via
  * `PhysioAligner`, before the event enters the window state machine.
  * This type carries the raw session-relative event plus the Kafka
  * timing stamps; it does not carry the aligned ts.
  */
final case class StampedPhysioEvent(
  event: PhysioEvent,
  t1Ms: Long,
  tSrcMs: Long
)

/** Merged input event — either a spatial event or a physio event,
  * tagged so the downstream pipeline can dispatch.
  *
  * Produced by `Consumer.streamBoth` (single subscription over both
  * topics). This is the `InputEvent` ADT the architecture diagram
  * calls `mergedInput()`.
  */
sealed trait InputEvent:
  def offset: Offset
  def t1Ms: Long
  def tSrcMs: Long

final case class SpatialInput(
  stamped: StampedSpatialEvent,
  offset: Offset
) extends InputEvent:
  def t1Ms: Long   = stamped.t1Ms
  def tSrcMs: Long = stamped.tSrcMs

final case class PhysioInput(
  stamped: StampedPhysioEvent,
  offset: Offset
) extends InputEvent:
  def t1Ms: Long   = stamped.t1Ms
  def tSrcMs: Long = stamped.tSrcMs


object Consumer:

  /** Build `ConsumerSettings` from the full `AppConfig`. Both topics
    * share the same settings (same broker, same group, same tuning).
    */
  def settings(config: AppConfig): ConsumerSettings =
    ConsumerSettings(config.kafka.bootstrapServers.split(",").toList)
      .withGroupId(config.kafka.groupId)
      .withProperty("auto.offset.reset", config.kafka.consumer.offsetReset)
      .withProperty("fetch.min.bytes", config.kafka.consumer.fetchMinBytes.toString)
      .withProperty("fetch.max.wait.ms", config.kafka.consumer.fetchMaxWaitMs.toString)
      .withProperty("enable.auto.commit", "false")
      .withClientId("feature-transform-zio")

  /** Single subscription over BOTH topics (spatial + physio), then
    * dispatch by `record.record.topic()`.
    *
    * **Why one `plainStream` instead of two:** a `Consumer` has a
    * single subscription. Calling `plainStream` twice on the same
    * `Consumer` — once for `spatialTopic`, once for `physioTopic` —
    * replaces the first subscription with the second (or, if the
    * streams are merged, one of them completing drops its topics from
    * the subscription). The observed symptom was the subscription
    * changing from `[physio, spatial]` to `[spatial]` and the physio
    * partitions being revoked — the physio stream was dropped, no
    * physio records were consumed, and the join never fired.
    *
    * This `plainStream` subscribes to `Subscription.topics(spatialTopic,
    * physioTopic)` — one subscription, both topics — and each record
    * is parsed as `SpatialTelemetry` or `PhysioTelemetry` depending
    * on which topic it came from. The result is a merged
    * `ZStream[Consumer, Throwable, InputEvent]`, which the downstream
    * pipeline consumes as `mergedInput()`.
    *
    * Yields `InputEvent` (either `SpatialInput` or `PhysioInput`),
    * each carrying its `Offset` (committed by `Main` after the
    * enriched record is produced) and the Kafka timing stamps
    * (`t1Ms`, `tSrcMs`).
    */
  def streamBoth(
    config: AppConfig,
    alignmentT0Ms: Long
  ): ZStream[Consumer, Throwable, InputEvent] =
    ZStream.serviceWithStream[Consumer] { consumer =>
      consumer
        .plainStream(
          Subscription.topics(config.kafka.spatialTopic, config.kafka.physioTopic),
          Serde.byteArray,
          Serde.byteArray
        )
        .mapChunksZIO { chunk =>
          ZIO.foreach(chunk) { record =>
            ZIO.attempt {
              val t1Ms   = record.record.timestamp()
              val tSrcMs = java.lang.System.currentTimeMillis()
              val topic  = record.record.topic()
              val bytes  = record.record.value()

              if (topic == config.kafka.spatialTopic) {
                val proto = SpatialTelemetry.parseFrom(bytes)
                val event = SpatialEvent(
                  athleteId = proto.roverId,
                  lat       = proto.lat.getOrElse(0.0),
                  lon       = proto.lon.getOrElse(0.0),
                  ts        = proto.ts,
                  speed     = proto.speed.getOrElse(0.0),
                  heading   = proto.heading.getOrElse(0.0)
                )
                SpatialInput(
                  StampedSpatialEvent(event, t1Ms, tSrcMs),
                  record.offset
                )
              } else {
                val proto = PhysioTelemetry.parseFrom(bytes)
                val event = PhysioEvent(
                  athleteId       = proto.athleteId,
                  ts              = proto.ts,
                  isRPeak         = proto.isRPeak.getOrElse(false),
                  chestEcg        = proto.chestEcg.getOrElse(0.0),
                  wristPpg        = proto.wristPpg.getOrElse(0.0),
                  lowNoiseAccelX  = proto.lowNoiseAccelX.getOrElse(0.0),
                  lowNoiseAccelY  = proto.lowNoiseAccelY.getOrElse(0.0),
                  lowNoiseAccelZ  = proto.lowNoiseAccelZ.getOrElse(0.0),
                  wideRangeAccelX = proto.wideRangeAccelX.getOrElse(0.0),
                  wideRangeAccelY = proto.wideRangeAccelY.getOrElse(0.0),
                  wideRangeAccelZ = proto.wideRangeAccelZ.getOrElse(0.0),
                  gyroX           = proto.gyroX.getOrElse(0.0),
                  gyroY           = proto.gyroY.getOrElse(0.0),
                  gyroZ           = proto.gyroZ.getOrElse(0.0)
                )

                // Temporary timestamp diagnostic
                if (record.offset.offset % 500 == 0) {
                  val alignedTs = alignmentT0Ms + event.ts

                  java.lang.System.err.println(
                    s"[TS-DIAG][physio] " +
                    s"athlete=${event.athleteId} " +
                    s"rawEventTs=${event.ts} " +
                    s"alignedEventTs=$alignedTs " +
                    s"kafkaCreateTime=$t1Ms " +
                    s"alignedToKafkaDeltaMs=${t1Ms - alignedTs} " +
                    s"offset=${record.offset.offset}"
                  )
                }

                PhysioInput(
                  StampedPhysioEvent(event, t1Ms, tSrcMs),
                  record.offset
                )
              }
            }
          }.map(Chunk.fromIterable)
        }
    }

  // ============================================================
  // Backwards-compatible per-stream helpers
  //
  // If other code still calls `streamSpatial` / `streamPhysio`
  // directly (e.g. tests, or a Main that hasn't been updated to
  // use `streamBoth`), they are kept here as filter+collect on the
  // merged stream. Note: calling THESE two on the same Consumer
  // (as the old Main did) would re-introduce the bug — they each
  // build a `plainStream` with only their own topic. Use
  // `streamBoth` in the Main, not these. These are provided only
  // for code that wants a single-topic stream in isolation.
  // ============================================================

  /** Spatial-only stream (single-topic subscription). Kept for
    * callers that want only the spatial topic — do NOT call this
    * together with `streamPhysio` on the same `Consumer`; use
    * `streamBoth` instead.
    */
  def streamSpatial(
    config: AppConfig
  ): ZStream[Consumer, Throwable, (StampedSpatialEvent, Offset)] =
    ZStream.serviceWithStream[Consumer] { consumer =>
      consumer
        .plainStream(
          Subscription.topics(config.kafka.spatialTopic),
          Serde.byteArray,
          Serde.byteArray
        )
        .mapChunksZIO { chunk =>
          ZIO.foreach(chunk) { record =>
            ZIO.attempt {
              val t1Ms   = record.record.timestamp()
              val tSrcMs = java.lang.System.currentTimeMillis()
              val proto  = SpatialTelemetry.parseFrom(record.record.value())
              val event  = SpatialEvent(
                athleteId = proto.roverId,
                lat       = proto.lat.getOrElse(0.0),
                lon       = proto.lon.getOrElse(0.0),
                ts        = proto.ts,
                speed     = proto.speed.getOrElse(0.0),
                heading   = proto.heading.getOrElse(0.0)
              )
              (StampedSpatialEvent(event, t1Ms, tSrcMs), record.offset)
            }
          }.map(Chunk.fromIterable)
        }
    }

  /** Physio-only stream (single-topic subscription). Kept for callers
    * that want only the physio topic — do NOT call this together with
    * `streamSpatial` on the same `Consumer`; use `streamBoth` instead.
    */
  def streamPhysio(
    config: AppConfig
  ): ZStream[Consumer, Throwable, (StampedPhysioEvent, Offset)] =
    ZStream.serviceWithStream[Consumer] { consumer =>
      consumer
        .plainStream(
          Subscription.topics(config.kafka.physioTopic),
          Serde.byteArray,
          Serde.byteArray
        )
        .mapChunksZIO { chunk =>
          ZIO.foreach(chunk) { record =>
            ZIO.attempt {
              val t1Ms   = record.record.timestamp()
              val tSrcMs = java.lang.System.currentTimeMillis()
              val proto  = PhysioTelemetry.parseFrom(record.record.value())
              val event  = PhysioEvent(
                athleteId       = proto.athleteId,
                ts              = proto.ts,
                isRPeak         = proto.isRPeak.getOrElse(false),
                chestEcg        = proto.chestEcg.getOrElse(0.0),
                wristPpg        = proto.wristPpg.getOrElse(0.0),
                lowNoiseAccelX  = proto.lowNoiseAccelX.getOrElse(0.0),
                lowNoiseAccelY  = proto.lowNoiseAccelY.getOrElse(0.0),
                lowNoiseAccelZ  = proto.lowNoiseAccelZ.getOrElse(0.0),
                wideRangeAccelX = proto.wideRangeAccelX.getOrElse(0.0),
                wideRangeAccelY = proto.wideRangeAccelY.getOrElse(0.0),
                wideRangeAccelZ = proto.wideRangeAccelZ.getOrElse(0.0),
                gyroX           = proto.gyroX.getOrElse(0.0),
                gyroY           = proto.gyroY.getOrElse(0.0),
                gyroZ           = proto.gyroZ.getOrElse(0.0)
              )
              (StampedPhysioEvent(event, t1Ms, tSrcMs), record.offset)
            }
          }.map(Chunk.fromIterable)
        }
    }
