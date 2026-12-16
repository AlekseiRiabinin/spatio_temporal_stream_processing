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
import cityrover.checkpoint.{
  CheckpointCoordinator,
  CheckpointPolicy,
  CheckpointStore,
  WindowStateCodec
}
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
          ZIO.foreach(chunk) {
            case (stamped: StampedSpatialEvent, offset) =>
              spatialAligner.align(stamped.event).map { aligned =>
                SpatialInput(
                  aligned,
                  stamped.t1Ms,
                  stamped.tSrcMs,
                  offset
                ): InputEvent
              }
          }.map(Chunk.fromIterable)
        }

    val physio: ZStream[Consumer, Throwable, InputEvent] =
      KafkaConsumer
        .streamPhysio(config)
        .mapChunksZIO { chunk =>
          ZIO.foreach(chunk) {
            case (stamped: StampedPhysioEvent, offset) =>
              physioAligner.align(stamped.event).map { aligned =>
                PhysioInput(
                  aligned,
                  stamped.t1Ms,
                  stamped.tSrcMs,
                  offset
                ): InputEvent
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
    coordinator: CheckpointCoordinator,
    substream: ZStream[Consumer, Throwable, InputEvent]
  ): ZIO[Consumer & Producer, Throwable, Unit] =
    for
      restored <- coordinator.restore(athleteId)
      initialState   = restored.map(_._1).getOrElse(WindowState.empty)
      initialOffsets = restored.map(_._2).getOrElse(CheckpointCoordinator.Offsets.empty)

      _ <- logRestore(athleteId, restored, initialOffsets)

      lastSnapshotAt <- Ref.make(0L)
      eventCount     <- Ref.make(0L)

      _ <- substream
             .mapAccum(initialState)((state, input) => stepAthlete(state, input, config))
             .mapChunksZIO(chunk =>
                processChunk(
                  athleteId,
                  chunk,
                  config,
                  metrics,
                  coordinator,
                  lastSnapshotAt,
                  eventCount
                )
             )
             .runDrain
    yield ()

  /** The per-event step of `mapAccum`. Returns the new state and the
    * per-event output (a named case class, not an 8-tuple).
    */
  private def stepAthlete(
    state: WindowState,
    input: InputEvent,
    config: AppConfig
  ): (WindowState, StepOutput) =
    val tStart = java.lang.System.currentTimeMillis()

    val (newState, fired) =
      input match
        case SpatialInput(event, _, _, _) =>
          EventTimeWindow.stepSpatial(state, event, config.window, tStart, envelopeFor)
        case PhysioInput(event, _, _, _) =>
          EventTimeWindow.stepPhysio(state, event, config.window, tStart, envelopeFor)

    val tDone = java.lang.System.currentTimeMillis()

    val (t1Ms, tSrcMs, offset) =
      input match
        case SpatialInput(_, t1, tSrc, off) => (t1, tSrc, off)
        case PhysioInput(_, t1, tSrc, off)  => (t1, tSrc, off)

    val firedWithTiming =
      fired.map(ev => FiredWithTiming(ev, t1Ms, tSrcMs, tStart, tDone))

    (
      newState,
      StepOutput(newState, offset, t1Ms, tSrcMs, tStart, tDone, input, firedWithTiming)
    )

  /** The per-event output of `mapAccum` — named fields instead of an
    * 8-tuple. Makes `processChunk` readable and Metals can resolve the
    * field types directly.
    */
  private final case class StepOutput(
    state: WindowState,
    offset: Offset,
    t1Ms: Long,
    tSrcMs: Long,
    tStart: Long,
    tDone: Long,
    input: InputEvent,
    fired: Chunk[FiredWithTiming]
  )

  /** The `mapChunksZIO` body, extracted to a named function. Flat body:
    * a few `val`s, then one `*>` chain. No nested `{}` blocks inside
    * the stream operator.
    */
  private def processChunk(
    athleteId: String,
    chunk: Chunk[StepOutput],
    config: AppConfig,
    metrics: Metrics,
    coordinator: CheckpointCoordinator,
    lastSnapshotAt: Ref[Long],
    eventCount: Ref[Long]
  ): ZIO[Producer, Throwable, Chunk[Nothing]] =
    val steps = chunk.toSeq

    val allOffsets = OffsetBatch(steps.map(_.offset))
    val allFired = steps.flatMap(_.fired)

    val stateAfterChunk =
      steps.lastOption.map(_.state).getOrElse(WindowState.empty)

    val elementMetrics = ZIO.foreachDiscard(steps)(recordElementMetrics(metrics, _))
    val tSinkEnqueueMs = java.lang.System.currentTimeMillis()

    val firedMetrics =
      ZIO.foreachDiscard(steps)(recordFiredMetrics(metrics, _, tSinkEnqueueMs))

    val firedEvents = Chunk.fromIterable(allFired.map(_.event))

    val produceEffect: ZIO[Producer, Throwable, Unit] =
      if firedEvents.isEmpty then ZIO.unit
      else KafkaProducer.produceChunk(config, firedEvents).unit

    val updateOffsets: ZIO[Any, Nothing, Unit] =
      computeOffsets(steps).flatMap(coordinator.updateOffsets(athleteId, _))

    val snapshot = maybeSnapshot(
      athleteId, stateAfterChunk, coordinator, lastSnapshotAt, eventCount, steps.size
    ).as(Chunk.empty)

    elementMetrics *>
    produceEffect *>
    firedMetrics *>
    allOffsets.commit *>
    updateOffsets *>
    snapshot

  /** Record queue / transform / kafka-to-zio metrics for one step. */
  private def recordElementMetrics(
    metrics: Metrics,
    step: StepOutput
  ): ZIO[Any, Nothing, Unit] =
    val sm = streamMetricsOf(metrics, step.input)
    val k2z =
      if step.t1Ms >= 0L then sm.kafkaToZio.update((step.tSrcMs - step.t1Ms).toDouble)
      else ZIO.unit
    val q = sm.queue.update((step.tStart - step.tSrcMs).toDouble)
    val t = sm.transform.update((step.tDone - step.tStart).toDouble)
    k2z *> q *> t

  /** Record emit / latency metrics for the fired events of one step. */
  private def recordFiredMetrics(
    metrics: Metrics,
    step: StepOutput,
    tSinkEnqueueMs: Long
  ): ZIO[Any, Nothing, Unit] =
    val sm = streamMetricsOf(metrics, step.input)
    ZIO.foreachDiscard(step.fired) { f =>
      val e = sm.emit.update((tSinkEnqueueMs - f.tTransformDoneMs).toDouble)
      val l =
        if f.t1Ms >= 0L then sm.latency.update((tSinkEnqueueMs - f.t1Ms).toDouble)
        else ZIO.unit
      e *> l
    }

  /** Compute the per-partition offsets for a chunk, per stream. */
  private def computeOffsets(
    steps: Seq[StepOutput]
  ): ZIO[Any, Nothing, CheckpointCoordinator.Offsets] =
    ZIO.succeed {
      val spatialOffsets =
        steps.collect {
          case StepOutput(_, off, _, _, _, _, _: SpatialInput, _) =>
            off.partition.toString -> (off.offset + 1L)
        }.toMap
      val physioOffsets =
        steps.collect {
          case StepOutput(_, off, _, _, _, _, _: PhysioInput, _) =>
            off.partition.toString -> (off.offset + 1L)
        }.toMap
      CheckpointCoordinator.Offsets(spatialOffsets, physioOffsets)
    }

  /** Log the restore status for one athlete. */
  private def logRestore(
    athleteId: String,
    restored: Option[(WindowState, CheckpointCoordinator.Offsets)],
    initialOffsets: CheckpointCoordinator.Offsets
  ): ZIO[Any, Nothing, Unit] =
    ZIO.logInfo(
      s"Athlete $athleteId: " +
        (if restored.isDefined then
           s"restored from checkpoint (" +
             s"${initialOffsets.spatial.size} spatial, " +
             s"${initialOffsets.physio.size} physio)"
         else "starting fresh")
    )

  /** Snapshot if the policy says it's due for this athlete.
    *
    * Called after each chunk's produce+commit. The `state` is the
    * athlete's `WindowState` after the chunk — `processChunk` extracts
    * it from the last `StepOutput.state` in the chunk. The state size
    * and event rate are passed to the policy; the fixed policy ignores
    * them, the adaptive policy uses them.
    */
  private def maybeSnapshot(
    athleteId: String,
    state: WindowState,
    coordinator: CheckpointCoordinator,
    lastSnapshotAt: Ref[Long],
    eventCount: Ref[Long],
    chunkSize: Int
  ): ZIO[Any, Throwable, Unit] =
    for
      _     <- eventCount.update(_ + chunkSize)
      now   <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      last  <- lastSnapshotAt.get
      count <- eventCount.get
      size  <- WindowStateCodec.sizeOf(state)
      rate  = count.toDouble / math.max(1L, now - last) * 1000.0
      interval <- coordinator.nextInterval(athleteId, size, rate)

      _ <- ZIO.when((now - last) >= interval.toMillis) {
        for
          offsets <- coordinator.currentOffsets(athleteId)
          _       <- coordinator.snapshot(athleteId, state, offsets)
          _       <- lastSnapshotAt.set(now)
          _       <- eventCount.set(0L)
          _       <- ZIO.logInfo(
            s"Athlete $athleteId: snapshot taken " +
              s"(state=$size bytes, rate=$rate ev/s)"
          )
        yield ()
      }
    yield ()

  private def streamMetricsOf(
    metrics: Metrics,
    input: InputEvent
  ): StreamMetrics =
    input match
      case _: SpatialInput => metrics.spatial
      case _: PhysioInput  => metrics.physio

  // ============================================================
  // Pipeline (fiber-per-key)
  // ============================================================

  private def pipeline(
    config: AppConfig,
    metrics: Metrics,
    coordinator: CheckpointCoordinator,
    spatialAligner: SpatialAligner,
    physioAligner: PhysioAligner
  ): ZStream[Consumer & Producer, Throwable, Nothing] =
    mergedInput(config, spatialAligner, physioAligner)
      .groupByKey(athleteIdOf) { case (athleteId, substream) =>
        ZStream.fromZIO(
          athletePipeline(
            athleteId,
            config,
            metrics,
            coordinator,
            substream
          )
        )
      }
      .drain

  // ============================================================
  // Metrics HTTP server
  // ============================================================

  private val metricsRoute: Routes[PrometheusPublisher, Response] =
    Routes(
      Method.GET / "metrics" ->
        handler(
          ZIO.serviceWithZIO[PrometheusPublisher](
            _.get.map(Response.text)
          )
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

      checkpointPolicy = CheckpointPolicy.fixed(config.checkpoint.interval)

      checkpointStoreLayer = CheckpointStore.layer(
        endpoint  = java.net.URI.create(config.checkpoint.endpoint),
        accessKey = config.checkpoint.accessKey,
        secretKey = config.checkpoint.secretKey,
        region    = config.checkpoint.region,
        bucket    = config.checkpoint.bucket,
        prefix    = config.checkpoint.prefix
      )

      store <- ZIO.service[CheckpointStore].provideLayer(checkpointStoreLayer)

      (coordinator, _offsetsRef) <- CheckpointCoordinator.make(
        store,
        checkpointPolicy,
        config.checkpoint.jobVersion
      )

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

      pipelineStream: ZStream[Consumer & Producer, Throwable, Nothing] =
        pipeline(
          config,
          metrics,
          coordinator,
          spatialAligner,
          physioAligner
        )

      _ <- pipelineStream.runDrain.provideSomeLayer(
        ZLayer.scoped(Consumer.make(consumerSettings)) ++
          ZLayer.scoped(Producer.make(producerSettings))
      )

      _ <- serverFiber.interrupt
    yield ()).provide(ConfigLoader.live)
