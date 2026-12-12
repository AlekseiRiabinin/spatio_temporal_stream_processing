package cityrover

import zio._
import zio.http._
import zio.kafka.consumer.{Consumer, Offset, OffsetBatch}
import zio.kafka.producer.Producer
import zio.metrics.connectors.prometheus.PrometheusPublisher
import zio.metrics.connectors.{MetricsConfig => ZioMetricsConfig, prometheus}
import zio.metrics.Metric
import zio.metrics.Metric.Histogram
import zio.stream.ZStream

import cityrover.alignment.{PhysioAligner, SpatialAligner}
import cityrover.kafka.{
  Consumer => KafkaConsumer,
  Producer => KafkaProducer,
  StampedPhysioEvent,
  StampedSpatialEvent
}
import cityrover.metrics.LatencyMetrics
import cityrover.model.{
  EnrichedAthleteEvent,
  FeatureEnvelope,
  PhysioEvent,
  SpatialEvent
}
import cityrover.util.{AppConfig, ConfigLoader}
import cityrover.window.{EventTimeWindow, WindowState}


object Main extends ZIOAppDefault:

  // ============================================================
  // Envelope construction
  // ============================================================

  private def envelopeFor(
    lastEvent: SpatialEvent,
    windowEndTs: Long
  ): FeatureEnvelope =
    FeatureEnvelope(
      athleteId        = lastEvent.athleteId,
      ts               = lastEvent.ts,
      lat              = lastEvent.lat,
      lon              = lastEvent.lon,
      speed            = lastEvent.speed,
      heading          = lastEvent.heading,
      windowEndTs      = windowEndTs,
      featureVersion   = "v1",
      featureTimestamp = windowEndTs,
      featureLatencyMs = 0L,
      processingTimeMs = 0L
    )

  // ============================================================
  // Metrics
  // ============================================================

  private final case class StreamMetrics(
    kafkaToZio: Histogram[Double],
    queue: Histogram[Double],
    transform: Histogram[Double],
    emit: Histogram[Double],
    latency: Histogram[Double]
  )

  private def buildStreamMetrics(
    config: AppConfig,
    stream: String
  ): StreamMetrics =
    StreamMetrics(
      kafkaToZio = LatencyMetrics.kafkaToZioMs(config.metrics, "transform", stream),
      queue      = LatencyMetrics.queueMs(config.metrics, "transform", stream),
      transform  = LatencyMetrics.transformMs(config.metrics, "transform", stream),
      emit       = LatencyMetrics.emitMs(config.metrics, "transform", stream),
      latency    = LatencyMetrics.latencyMs(config.metrics, "transform", stream)
    )

  private final case class Metrics(
    spatial: StreamMetrics,
    physio: StreamMetrics,
    droppedHalfPairs: Metric.Counter[Long]
  )

  private def buildMetrics(config: AppConfig): Metrics =
    Metrics(
      spatial          = buildStreamMetrics(config, "spatial"),
      physio           = buildStreamMetrics(config, "physio"),
      droppedHalfPairs = LatencyMetrics.droppedHalfPairs(config.metrics, "transform")
    )

  // ============================================================
  // Input event ADT
  // ============================================================

  private final case class FiredWithTiming(
    event: EnrichedAthleteEvent,
    t1Ms: Long,
    tSrcMs: Long,
    tTransformStartMs: Long,
    tTransformDoneMs: Long
  )

  private sealed trait InputEvent

  private final case class SpatialInput(
    event: SpatialEvent,
    t1Ms: Long,
    tSrcMs: Long,
    offset: Offset
  ) extends InputEvent

  private final case class PhysioInput(
    event: PhysioEvent,
    t1Ms: Long,
    tSrcMs: Long,
    offset: Offset
  ) extends InputEvent

  /** The key used for `groupByKey` and the per-athlete substreams. */
  private def athleteIdOf(input: InputEvent): String =
    input match
      case SpatialInput(ev, _, _, _) => ev.athleteId
      case PhysioInput(ev, _, _, _)  => ev.athleteId

  // ============================================================
  // Merged input stream
  // ============================================================

  private def mergedInput(
    config: AppConfig,
    spatialAligner: SpatialAligner,
    physioAligner: PhysioAligner
  ): ZStream[Consumer, Throwable, InputEvent] =

    val spatial: ZStream[Consumer, Throwable, InputEvent] =
      KafkaConsumer
        .streamSpatial(config)
        .mapChunksZIO { chunk =>
          ZIO.foreach(chunk) { case (stamped: StampedSpatialEvent, offset) =>
            spatialAligner.align(stamped.event).map { aligned =>
              SpatialInput(aligned, stamped.t1Ms, stamped.tSrcMs, offset): InputEvent
            }
          }.map(Chunk.fromIterable)
        }

    val physio: ZStream[Consumer, Throwable, InputEvent] =
      KafkaConsumer
        .streamPhysio(config)
        .mapChunksZIO { chunk =>
          ZIO.foreach(chunk) { case (stamped: StampedPhysioEvent, offset) =>
            physioAligner.align(stamped.event).map { aligned =>
              PhysioInput(aligned, stamped.t1Ms, stamped.tSrcMs, offset): InputEvent
            }
          }.map(Chunk.fromIterable)
        }

    spatial.merge(physio)

  // ============================================================
  // Per-athlete pipeline (fiber-per-key)
  // ============================================================

  /** The per-athlete pipeline: consume one athlete's events, run the
    * window state machine on that athlete's own `WindowState`, produce
    * the fired enriched events to the enriched topic, and commit that
    * athlete's offsets.
    *
    * Each athlete's substream runs on its own fiber (via `groupByKey` +
    * `mapZIO`). The state is per-athlete — a snapshot of one athlete's
    * state doesn't pause another athlete's fiber.
    *
    * The `Producer` is shared (it's a service, thread-safe). The
    * `StreamMetrics` are shared (the histograms are global; the
    * `stream` label distinguishes spatial/physio, not per-athlete).
    * The offsets are per-athlete — each fiber commits its own stream's
    * offsets after producing that athlete's fired events.
    */
  private def athletePipeline(
    athleteId: String,
    config: AppConfig,
    metrics: Metrics,
    substream: ZStream[Consumer, Throwable, InputEvent]
  ): ZIO[Consumer & Producer, Throwable, Unit] =

    substream
      .mapAccum(WindowState.empty) { (state, input) =>
        val tTransformStartMs = java.lang.System.currentTimeMillis()

        val (newState, fired) =
          input match
            case SpatialInput(event, _, _, _) =>
              EventTimeWindow.stepSpatial(
                state, event, config.window, tTransformStartMs, envelopeFor
              )
            case PhysioInput(event, _, _, _) =>
              EventTimeWindow.stepPhysio(
                state, event, config.window, tTransformStartMs, envelopeFor
              )

        val tTransformDoneMs = java.lang.System.currentTimeMillis()

        val (t1Ms, tSrcMs, offset) = input match
          case SpatialInput(_, t1, tSrc, off) => (t1, tSrc, off)
          case PhysioInput(_,  t1, tSrc, off) => (t1, tSrc, off)

        val firedWithTiming: Chunk[FiredWithTiming] =
          fired.map(ev =>
            FiredWithTiming(
              event             = ev,
              t1Ms              = t1Ms,
              tSrcMs            = tSrcMs,
              tTransformStartMs = tTransformStartMs,
              tTransformDoneMs  = tTransformDoneMs
            )
          )

        (
          newState,
          (offset, t1Ms, tSrcMs, tTransformStartMs, tTransformDoneMs, input, firedWithTiming)
        )
      }
      .mapChunksZIO { chunk =>
        val pairs = chunk.toSeq

        val allOffsets = OffsetBatch(pairs.map(_._1))
        val allFired   = pairs.flatMap(_._7)

        // queue_ms / transform_ms / kafka_to_zio_ms: one observation
        // per consumed event.
        val elementMetrics: ZIO[Any, Nothing, Unit] =
          ZIO.foreachDiscard(pairs) {
            case (_, t1Ms, tSrcMs, tStart, tDone, input, _) =>
              val sm = streamMetricsOf(metrics, input)
              val k2z =
                if t1Ms >= 0L then
                  sm.kafkaToZio.update((tSrcMs - t1Ms).toDouble)
                else ZIO.unit
              val q = sm.queue.update((tStart - tSrcMs).toDouble)
              val t = sm.transform.update((tDone - tStart).toDouble)
              k2z *> q *> t
          }

        // emit_ms / latency_ms: one observation per fired event.
        val tSinkEnqueueMs = java.lang.System.currentTimeMillis()
        val firedMetrics: ZIO[Any, Nothing, Unit] =
          ZIO.foreachDiscard(pairs) { case (_, t1Ms, _, _, _, input, fired) =>
            val sm = streamMetricsOf(metrics, input)
            ZIO.foreachDiscard(fired) { f =>
              val e = sm.emit.update((tSinkEnqueueMs - f.tTransformDoneMs).toDouble)
              val l =
                if f.t1Ms >= 0L then
                  sm.latency.update((tSinkEnqueueMs - f.t1Ms).toDouble)
                else ZIO.unit
              e *> l
            }
          }

        val firedEvents: Chunk[EnrichedAthleteEvent] =
          Chunk.fromIterable(allFired.map(_.event))

        val produceEffect: ZIO[Producer, Throwable, Unit] =
          if firedEvents.isEmpty then ZIO.unit
          else KafkaProducer.produceChunk(config, firedEvents).unit

        elementMetrics *>
        produceEffect *>
        firedMetrics *>
        allOffsets.commit.as(Chunk.empty)
      }
      .runDrain

  /** Select the per-stream metrics for an `InputEvent`. */
  private def streamMetricsOf(metrics: Metrics, input: InputEvent): StreamMetrics =
    input match
      case _: SpatialInput => metrics.spatial
      case _: PhysioInput  => metrics.physio

  // ============================================================
  // Pipeline (fiber-per-key)
  // ============================================================

  private def pipeline(
    config: AppConfig,
    metrics: Metrics,
    spatialAligner: SpatialAligner,
    physioAligner: PhysioAligner
  ): ZStream[Consumer & Producer, Throwable, Nothing] =
    mergedInput(config, spatialAligner, physioAligner)
      .groupByKey(athleteIdOf) { case (athleteId, substream) =>
        ZStream.fromZIO(athletePipeline(athleteId, config, metrics, substream))
      }
      .drain

  // ============================================================
  // Metrics HTTP server
  // ============================================================

  private val metricsRoute: Routes[PrometheusPublisher, Response] =
    Routes(
      Method.GET / "metrics" ->
        handler(
          ZIO.serviceWithZIO[PrometheusPublisher](_.get.map(Response.text))
        )
    )

  // ============================================================
  // Run
  // ============================================================

  override def run: ZIO[ZIOAppArgs & Scope, Any, Any] =
    (for
      config <- ZIO.service[AppConfig]
      _ <- ZIO.logInfo(
        s"Starting feature-transform-zio: " +
        s"spatial=${config.kafka.spatialTopic}, " +
        s"physio=${config.kafka.physioTopic}, " +
        s"enriched=${config.kafka.enrichedTopic}, " +
        s"metricsPort=${config.metrics.httpPort}"
      )
      metrics          = buildMetrics(config)
      consumerSettings = KafkaConsumer.settings(config)
      producerSettings = KafkaProducer.settings(config)

      t0Ref <- Ref.make(Option.empty[Long])
      spatialAligner = new SpatialAligner(t0Ref)
      physioAligner  = new PhysioAligner(t0Ref, config.alignment.sessionOffsets)

      serverConfig = ZLayer.succeed(
        Server.Config.default.port(config.metrics.httpPort)
      )

      serverFiber <- Server
        .serve(metricsRoute)
        .provide(
          serverConfig,
          Server.live,
          prometheus.publisherLayer,
          prometheus.prometheusLayer,
          ZLayer.succeed(ZioMetricsConfig(5.seconds))
        )
        .fork

      _ <- pipeline(config, metrics, spatialAligner, physioAligner).runDrain
            .provideSomeLayer(
              ZLayer.scoped(Consumer.make(consumerSettings)) ++
              ZLayer.scoped(Producer.make(producerSettings))
            )

      _ <- serverFiber.interrupt
    yield ()).provide(ConfigLoader.live)
