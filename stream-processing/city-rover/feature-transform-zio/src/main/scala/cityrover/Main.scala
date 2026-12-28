package cityrover

import zio._
import zio.http._
import zio.kafka.consumer.{Consumer, Offset, OffsetBatch}
import zio.kafka.producer.Producer
import zio.metrics.connectors.prometheus.PrometheusPublisher
import zio.metrics.connectors.{MetricsConfig => ZioMetricsConfig, prometheus}
import zio.metrics.Metric
import zio.metrics.Metric.Histogram
import zio.s3.S3
import zio.stream.ZStream

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.regions.Region

import java.net.URI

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
    * The `S3` client is **shared** — it is provided once at the top of
    * the job, so all 19 athletes' fibers share the one `S3` client (and
    * its one Netty event loop) for `coordinator.restore` /
    * `coordinator.snapshot`. Building the `S3` client per-fiber was the
    * cause of the `event executor terminated` crash.
    */
  private def athletePipeline(
    athleteId: String,
    config: AppConfig,
    metrics: Metrics,
    coordinator: CheckpointCoordinator,
    substream: ZStream[Consumer, Throwable, InputEvent]
  ): ZIO[Consumer & Producer & S3, Throwable, Unit] =
    for
      restored <- coordinator.restore(athleteId)
      initialState   = restored.map(_._1).getOrElse(WindowState.empty)
      initialOffsets = restored.map(_._2).getOrElse(CheckpointCoordinator.Offsets.empty)

      _ <- logRestore(athleteId, restored, initialOffsets)

      lastSnapshotAt <- Ref.make(0L)
      eventCount     <- Ref.make(0L)

      lastStateLogAt <- Ref.make(0L)

      _ <- substream
             .mapAccum(initialState)((state, input) => stepAthlete(state, input, config))
             .mapChunksZIO(chunk =>
               processChunk(
                 athleteId, chunk, config, metrics,
                 coordinator, lastSnapshotAt, eventCount
               ).timed.flatMap { result =>
                 logState(athleteId, chunk, result._1, lastStateLogAt).as(result._2)
               }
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
    *
    * Requires `Producer` (to produce enriched events) and `S3` (for
    * `maybeSnapshot` → `coordinator.snapshot` → `store.saveForAthlete`
    * → `s3.putObject`). Both are shared top-level services.
    */
  private def processChunk(
    athleteId: String,
    chunk: Chunk[StepOutput],
    config: AppConfig,
    metrics: Metrics,
    coordinator: CheckpointCoordinator,
    lastSnapshotAt: Ref[Long],
    eventCount: Ref[Long]
  ): ZIO[Producer & S3, Throwable, Chunk[Nothing]] =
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

    val snapshot: ZIO[S3, Throwable, Chunk[Nothing]] =
      maybeSnapshot(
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

  /** Temporary diagnostic: at most one line per athlete every 5 s. */
  private def logState(
    athleteId: String,
    chunk: Chunk[StepOutput],
    chunkTime: Duration,
    lastLogAt: Ref[Long]
  ): UIO[Unit] =
    ZIO.foreachDiscard(chunk.lastOption) { last =>
      for
        now  <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
        prev <- lastLogAt.get
        _ <- ZIO.when(now - prev >= 5000L) {
          val s = last.state
          val input = last.input match
            case SpatialInput(e, _, _, _) => s"spatial ts=${e.ts}"
            case PhysioInput(e, _, _, _)  => s"physio ts=${e.ts}"
          val transformMs = chunk.map(x => x.tDone - x.tStart).sum
          val fired       = chunk.map(_.fired.size).sum

          lastLogAt.set(now) *> ZIO.logInfo(
            s"STATE $athleteId $input chunk=${chunk.size} " +
              s"chunkMs=${chunkTime.toMillis} transformMs=$transformMs fired=$fired " +
              s"spatialWindows=${s.spatialAccs.size} physioWindows=${s.physioAccs.size} " +
              s"spatialWm=${s.spatialWatermarks} physioWm=${s.physioWatermarks}"
          )
        }
      yield ()
    }

  /** Snapshot if the policy says it's due for this athlete.
    *
    * Called after each chunk's produce+commit. The `state` is the
    * athlete's `WindowState` after the chunk — `processChunk` extracts
    * it from the last `StepOutput.state` in the chunk. The state size
    * and event rate are passed to the policy; the fixed policy ignores
    * them, the adaptive policy uses them.
    *
    * Requires `S3` (the `coordinator.snapshot` → `store.saveForAthlete`
    * → `s3.putObject`). The `S3` is the shared top-level client.
    */
  private def maybeSnapshot(
    athleteId: String,
    state: WindowState,
    coordinator: CheckpointCoordinator,
    lastSnapshotAt: Ref[Long],
    eventCount: Ref[Long],
    chunkSize: Int
  ): ZIO[S3, Throwable, Unit] =
    for
      _   <- eventCount.update(_ + chunkSize)
      now <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      last <- lastSnapshotAt.get

      // The interval check first: for the fixed policy the interval is a
      // constant (config.checkpoint.intervalMs); no state encode needed.
      // For the adaptive policy the interval depends on size/rate — but
      // the size/rate are only meaningful when we're about to snapshot,
      // so computing them here (inside the `when`, after the coarse
      // check) is fine.
      intervalMs <- coordinator.nextInterval(athleteId, 0L, 0.0).map(_.toMillis)

      _ <- ZIO.when((now - last) >= intervalMs) {
        for
          count     <- eventCount.get
          sized     <- WindowStateCodec.sizeOf(state).timed
          size       = sized._2
          rate       = count.toDouble / math.max(1L, now - last) * 1000.0
          realIntervalMs <- coordinator.nextInterval(athleteId, size, rate).map(_.toMillis)
          _ <- ZIO.when((now - last) >= realIntervalMs) {
            for
              offsets <- coordinator.currentOffsets(athleteId)
              saved   <- coordinator.snapshot(athleteId, state, offsets).timed
              _       <- lastSnapshotAt.set(now)
              _       <- eventCount.set(0L)
              _       <- ZIO.logInfo(
                s"Athlete $athleteId: snapshot taken " +
                  s"(state=$size bytes, rate=$rate ev/s, " +
                  s"sizeOfMs=${sized._1.toMillis}, saveMs=${saved._1.toMillis})"
              )
            yield ()
          }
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
  ): ZStream[Consumer & Producer & S3, Throwable, Nothing] =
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
  // S3 layer — built ONCE at the top, shared by all athletes' fibers
  // ============================================================

  private def s3Layer(config: AppConfig): ZLayer[Any, Throwable, S3] =
    zio.s3.live(
      region         = Region.of(config.checkpoint.region),
      credentials    = AwsBasicCredentials.create(
                         config.checkpoint.accessKey,
                         config.checkpoint.secretKey
                       ),
      uriEndpoint    = Some(URI.create(config.checkpoint.endpoint)),
      forcePathStyle = Some(true)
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

      fixedT0 <- System.env("ALIGNMENT_T0_MS").map(_.flatMap(_.toLongOption))

      _ <- ZIO.fail(new IllegalStateException("ALIGNMENT_T0_MS is missing or invalid"))
              .when(fixedT0.isEmpty)      

      t0Ref   <- Ref.make(fixedT0)

      spatialAligner = new SpatialAligner(t0Ref)
      physioAligner  = new PhysioAligner(t0Ref, config.alignment.sessionOffsets)

      checkpointPolicy = CheckpointPolicy.fixed(config.checkpoint.interval)

      // ── S3 / CheckpointStore / CheckpointCoordinator — built ONCE ──
      //
      // The S3 client (and its Netty event loop) is a long-lived
      // singleton provided to the whole run. All 19 athletes' fibers
      // share it via `coordinator.restore` / `coordinator.snapshot`
      // (which now require `S3` from the environment). This is the fix
      // for the `event executor terminated` crash — the S3 client is
      // no longer built per-fiber / per-call.
      s3 = s3Layer(config)
      storeLayer = s3 >>> CheckpointStore.layer(
                     config.checkpoint.bucket,
                     config.checkpoint.prefix
                   )
      store <- ZIO.service[CheckpointStore].provideLayer(storeLayer)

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

      pipelineStream: ZStream[Consumer & Producer & S3, Throwable, Nothing] =
        pipeline(
          config,
          metrics,
          coordinator,
          spatialAligner,
          physioAligner
        )

      // ── Provide the shared S3 to the pipeline ──
      //
      // `pipelineStream` requires `Consumer & Producer & S3` (the S3
      // via `coordinator.restore` / `coordinator.snapshot` in each
      // athlete's fiber). The `S3` layer is built ONCE here and provided
      // to the whole stream — one S3 client, one Netty event loop,
      // shared by all 19 athletes' fibers.
      _ <- pipelineStream.runDrain.provideSomeLayer(
        ZLayer.scoped(Consumer.make(consumerSettings)) ++
          ZLayer.scoped(Producer.make(producerSettings)) ++
          s3
      )

      _ <- serverFiber.interrupt
    yield ()).provide(ConfigLoader.live)
