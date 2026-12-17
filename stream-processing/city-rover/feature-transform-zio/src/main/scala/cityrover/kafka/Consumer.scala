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


object Consumer:

  /** Build `ConsumerSettings` from the full `AppConfig`. Both streams
    * share the same settings (same broker, same group, same tuning);
    * only the subscription topic differs.
    */
  def settings(config: AppConfig): ConsumerSettings =
    ConsumerSettings(config.kafka.bootstrapServers.split(",").toList)
      .withGroupId(config.kafka.groupId)
      .withProperty("auto.offset.reset", config.kafka.consumer.offsetReset)
      .withProperty("fetch.min.bytes", config.kafka.consumer.fetchMinBytes.toString)
      .withProperty("fetch.max.wait.ms", config.kafka.consumer.fetchMaxWaitMs.toString)
      .withProperty("enable.auto.commit", "false")
      .withClientId("feature-transform-zio")

  /** Spatial telemetry stream: protobuf `SpatialTelemetry` → `SpatialEvent`.
    *
    * The wire field `roverId` is renamed to `athleteId` at this
    * boundary. The proto retains `roverId` for compatibility with the
    * existing `rover-simulator` and the `spatial-json-protobuf`
    * Connector; the domain model uses the paper's vocabulary
    * (`athleteId`).
    *
    * The spatial-json-protobuf plugin maps the simulator's `rover-N`
    * to one of the 19 Wrist PPG session IDs before producing to
    * `rover-telemetry-protobuf`, so `proto.roverId` already carries a
    * session ID here (e.g. `s1_high_resistance_bike`) — matching the
    * physio stream's `athleteId` (the `record_id`).
    *
    * The proto's `edgeId` and `routeId` fields are ignored (the domain
    * type doesn't carry them; they're routing concepts, not athlete
    * monitoring).
    *
    * Yields `(StampedSpatialEvent, Offset)`. The offset is committed
    * by `Main` after the enriched record is produced.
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
              val t1Ms = record.record.timestamp()
              val tSrcMs = java.lang.System.currentTimeMillis()
              val proto = SpatialTelemetry.parseFrom(record.record.value())
              val event = SpatialEvent(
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

  /** Physiological telemetry stream: protobuf `PhysioTelemetry` →
    * `PhysioEvent`.
    *
    * The `athleteId` is carried through unchanged — the physio ingestion
    * already produces it (from `record_id` at the JSON→protobuf
    * converter, or from the source's `record_id` if the converter
    * renames). No rename at this boundary.
    *
    * The event's `ts` is **session-relative ms**, not epoch-ms. The
    * `PhysioAligner` in `Main` maps it to epoch-ms before the event
    * enters the window state machine.
    *
    * All `optional` proto fields default to `0.0` / `false` on parse.
    *
    * Yields `(StampedPhysioEvent, Offset)`. The offset is committed by
    * `Main` after the enriched record is produced.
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
              val t1Ms = record.record.timestamp()
              val tSrcMs = java.lang.System.currentTimeMillis()
              val proto = PhysioTelemetry.parseFrom(record.record.value())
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
              (StampedPhysioEvent(event, t1Ms, tSrcMs), record.offset)
            }
          }.map(Chunk.fromIterable)
        }
    }
