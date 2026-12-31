
package cityrover

import zio._
import zio.http._
import zio.kafka.consumer.{Consumer, Offset}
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
  SpatialInput => KafkaSpatialInput,
  PhysioInput => KafkaPhysioInput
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

  private def athleteIdOf(input: InputEvent): String =
    input match
      case SpatialInput(ev, _, _, _) => ev.athleteId
      case PhysioInput(ev, _, _, _)  => ev.athleteId

  // ============================================================
  // Merged input stream
  // ============================================================

  /** One Kafka subscription for both input topics.
    *
    * Do not merge streamSpatial and streamPhysio here: each method
    * creates its own subscription on the same Consumer.
    */
  private def mergedInput(
    config: AppConfig,
    spatialAligner: SpatialAligner,
    physioAligner: PhysioAligner,
    alignmentT0Ms: Long
  ): ZStream[Consumer, Throwable, InputEvent] =

    KafkaConsumer.streamBoth(config, alignmentT0Ms).map {
      case KafkaSpatialInput(stamped, offset) =>
        SpatialInput(
          event  = spatialAligner.align(stamped.event),
          t1Ms   = stamped.t1Ms,
          tSrcMs = stamped.tSrcMs,
          offset = offset
        )

      case KafkaPhysioInput(stamped, offset) =>
        PhysioInput(
          event  = physioAligner.align(stamped.event),
          t1Ms   = stamped.t1Ms,
          tSrcMs = stamped.tSrcMs,
          offset = offset
        )
    }

  /** Determines whether an input record should be processed.
    *
    * During recovery, Kafka records are replayed from the consumer's
    * starting offsets. Some of these records may already be represented
    * in the restored per-athlete checkpoint state.
    *
    * The checkpoint stores the next offset to consume for each
    * topic-partition. Therefore:
    *
    *   - Records with offsets smaller than the saved offset are skipped.
    *   - Records with offsets equal to or greater than the saved offset
    *     are processed.
    *   - If no offset is stored for the partition, the record is processed.
    *
    * Spatial and physiological offsets are checked independently.
    *
    * @param input  Kafka input record being evaluated.
    * @param offsets Restored checkpoint offsets for this athlete.
    * @return true if the record should be processed; false otherwise.
    */
  private def shouldProcess(
    input: InputEvent,
    offsets: CheckpointCoordinator.Offsets
  ): Boolean =
    val (savedOffsets, offset) =
      input match
        case SpatialInput(_, _, _, off) =>
          (offsets.spatial, off)

        case PhysioInput(_, _, _, off) =>
          (offsets.physio, off)

    savedOffsets
      .get(offset.partition.toString)
      .forall(nextOffset => offset.offset >= nextOffset)

  // ============================================================
  // Per-athlete pipeline
  // ============================================================

  private def athletePipeline(
    athleteId: String,
    config: AppConfig,
    metrics: Metrics,
    coordinator: CheckpointCoordinator,
    substream: ZStream[Consumer, Throwable, InputEvent]
  ): ZIO[Consumer & Producer & S3, Throwable, Unit] =
    for
      restored <- coordinator.restore(athleteId)

      initialState =
        restored.map(_._1).getOrElse(WindowState.empty)

      initialOffsets =
        restored.map(_._2).getOrElse(CheckpointCoordinator.Offsets.empty)

      // Initialize in-memory offsets with the restored checkpoint offsets.
      _ <- coordinator.updateOffsets(athleteId, initialOffsets)

      _ <- logRestore(athleteId, restored, initialOffsets)

      now <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      lastSnapshotAt <- Ref.make(now)

      eventCount     <- Ref.make(0L)
      lastStateLogAt <- Ref.make(0L)

      acceptedCount <- Ref.make(0L)
      rejectedCount <- Ref.make(0L)

      _ <- substream
        .tap { input =>
          val (eventType, offset) = input match
            case SpatialInput(_, _, _, o) => ("spatial", o)
            case PhysioInput(_, _, _, o)  => ("physio", o)

          ZIO.when(offset.offset % 5000 == 0) {
            ZIO.logInfo(
              s"[FLOW-DIAG][athlete-input] " +
                s"athlete=$athleteId " +
                s"type=$eventType " +
                s"partition=${offset.partition} " +
                s"offset=${offset.offset}"
            )
          }
        }

        // Skip records already represented in the restored checkpoint.
        .filterZIO { input =>
          val accepted = shouldProcess(input, initialOffsets)

          val (eventType, offset) = input match
            case SpatialInput(_, _, _, o) => ("spatial", o)
            case PhysioInput(_, _, _, o)  => ("physio", o)

          if accepted then
            acceptedCount.update(_ + 1L) *>
              ZIO.when(offset.offset % 5000 == 0) {
                ZIO.logInfo(
                  s"[FLOW-DIAG][accepted] " +
                    s"athlete=$athleteId " +
                    s"type=$eventType " +
                    s"partition=${offset.partition} " +
                    s"offset=${offset.offset}"
                )
              }.as(true)
          else
            rejectedCount.update(_ + 1L) *>
              ZIO.when(offset.offset % 5000 == 0) {
                ZIO.logWarning(
                  s"[FLOW-DIAG][filtered] " +
                    s"athlete=$athleteId " +
                    s"type=$eventType " +
                    s"partition=${offset.partition} " +
                    s"offset=${offset.offset} " +
                    s"savedOffsets=$initialOffsets"
                )
              }.as(false)
        }

        .mapAccum(initialState) { (state, input) =>
          stepAthlete(state, input, config)
        }

        .mapChunksZIO { chunk =>
          for
            accepted <- acceptedCount.get
            rejected <- rejectedCount.get

            _ <- ZIO.when(chunk.nonEmpty) {
              ZIO.logInfo(
                s"[FLOW-DIAG][chunk] " +
                  s"athlete=$athleteId " +
                  s"chunkSize=${chunk.size} " +
                  s"accepted=$accepted " +
                  s"rejected=$rejected"
              )
            }

            result <- processChunk(
              athleteId,
              chunk,
              config,
              metrics,
              coordinator,
              lastSnapshotAt,
              eventCount
            ).timed.flatMap { case (chunkTime, result) =>
              logState(
                athleteId,
                chunk,
                chunkTime,
                lastStateLogAt
              ).as(result)
            }
          yield result
        }
        .runDrain

    yield ()

  // ============================================================
  // Per-event state transition
  // ============================================================

  private def stepAthlete(
    state: WindowState,
    input: InputEvent,
    config: AppConfig
  ): (WindowState, StepOutput) =
    val tStart = java.lang.System.currentTimeMillis()

    val (newState, fired) =
      input match
        case SpatialInput(event, _, _, _) =>
          EventTimeWindow.stepSpatial(
            state,
            event,
            config.window,
            tStart,
            envelopeFor
          )

        case PhysioInput(event, _, _, _) =>
          EventTimeWindow.stepPhysio(
            state,
            event,
            config.window,
            tStart,
            envelopeFor
          )

    val tDone = java.lang.System.currentTimeMillis()

    val (t1Ms, tSrcMs, offset) =
      input match
        case SpatialInput(_, t1, tSrc, off) => (t1, tSrc, off)
        case PhysioInput(_, t1, tSrc, off)  => (t1, tSrc, off)

    val firedWithTiming =
      fired.map(ev =>
        FiredWithTiming(ev, t1Ms, tSrcMs, tStart, tDone)
      )

    (
      newState,
      StepOutput(
        state  = newState,
        offset = offset,
        t1Ms   = t1Ms,
        tSrcMs = tSrcMs,
        tStart = tStart,
        tDone  = tDone,
        input  = input,
        fired  = firedWithTiming
      )
    )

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

  // ============================================================
  // Chunk processing
  // ============================================================

  /** Process a chunk for one athlete.
    *
    * Important:
    * - Output is produced before the state checkpoint.
    * - Per-athlete Kafka commits are deliberately not performed here.
    * - Offset progress is recorded in the athlete checkpoint metadata.
    *
    * A partition-level commit coordinator is required before enabling
    * Kafka commits in this concurrent fiber-per-athlete design.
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

    val allFired = steps.flatMap(_.fired)

    val stateAfterChunk =
      steps.lastOption.map(_.state).getOrElse(WindowState.empty)

    val elementMetrics =
      ZIO.foreachDiscard(steps)(recordElementMetrics(metrics, _))

    val tSinkEnqueueMs = java.lang.System.currentTimeMillis()

    val firedMetrics =
      ZIO.foreachDiscard(
        steps
      )(recordFiredMetrics(metrics, _, tSinkEnqueueMs))

    val firedEvents =
      Chunk.fromIterable(allFired.map(_.event))

    val produceEffect: ZIO[Producer, Throwable, Unit] =
      if firedEvents.isEmpty then
        ZIO.unit
      else
        KafkaProducer.produceChunk(config, firedEvents).unit

    val updateOffsets: UIO[Unit] =
      computeOffsets(steps).flatMap(
        coordinator.updateOffsets(athleteId, _)
      )

    val snapshot: ZIO[S3, Throwable, Chunk[Nothing]] =
      maybeSnapshot(
        athleteId,
        stateAfterChunk,
        coordinator,
        lastSnapshotAt,
        eventCount,
        steps.size
      ).as(Chunk.empty)

    elementMetrics *>
      produceEffect *>
      firedMetrics *>
      updateOffsets *>
      snapshot

  // ============================================================
  // Offset tracking
  // ============================================================

  /** Record the next offset for each input topic-partition.
    *
    * These values are checkpoint metadata, not Kafka commits.
    * Kafka commits must be coordinated centrally at partition level.
    */
  private def computeOffsets(
    steps: Seq[StepOutput]
  ): UIO[CheckpointCoordinator.Offsets] =
    ZIO.succeed {
      def collectOffsets(
        inputs: Seq[StepOutput]
      ): Map[String, Long] =
        inputs
          .groupMapReduce(
            step => step.offset.partition.toString
          )(
            step => step.offset.offset + 1L
          )(
            math.max
          )

      val spatialSteps = steps.filter {
        case StepOutput(_, _, _, _, _, _, _: SpatialInput, _) => true
        case _ => false
      }

      val physioSteps = steps.filter {
        case StepOutput(_, _, _, _, _, _, _: PhysioInput, _) => true
        case _ => false
      }

      CheckpointCoordinator.Offsets(
        spatial = collectOffsets(spatialSteps),
        physio  = collectOffsets(physioSteps)
      )
    }

  // ============================================================
  // Metrics recording
  // ============================================================

  private def recordElementMetrics(
    metrics: Metrics,
    step: StepOutput
  ): ZIO[Any, Nothing, Unit] =
    val sm = streamMetricsOf(metrics, step.input)

    val k2z =
      if step.t1Ms >= 0L then
        sm.kafkaToZio.update((step.tSrcMs - step.t1Ms).toDouble)
      else
        ZIO.unit

    val q =
      sm.queue.update((step.tStart - step.tSrcMs).toDouble)

    val t =
      sm.transform.update((step.tDone - step.tStart).toDouble)

    k2z *> q *> t

  private def recordFiredMetrics(
    metrics: Metrics,
    step: StepOutput,
    tSinkEnqueueMs: Long
  ): ZIO[Any, Nothing, Unit] =
    val sm = streamMetricsOf(metrics, step.input)

    ZIO.foreachDiscard(step.fired) { f =>
      val emit =
        sm.emit.update(
          (tSinkEnqueueMs - f.tTransformDoneMs).toDouble
        )

      val latency =
        if f.t1Ms >= 0L then
          sm.latency.update((tSinkEnqueueMs - f.t1Ms).toDouble)
        else
          ZIO.unit

      emit *> latency
    }

  private def streamMetricsOf(
    metrics: Metrics,
    input: InputEvent
  ): StreamMetrics =
    input match
      case _: SpatialInput => metrics.spatial
      case _: PhysioInput  => metrics.physio

  // ============================================================
  // Restore logging
  // ============================================================

  private def logRestore(
    athleteId: String,
    restored: Option[(WindowState, CheckpointCoordinator.Offsets)],
    initialOffsets: CheckpointCoordinator.Offsets
  ): UIO[Unit] =
    ZIO.logInfo(
      s"Athlete $athleteId: " +
        (if restored.isDefined then
           s"restored from checkpoint (" +
             s"${initialOffsets.spatial.size} spatial, " +
             s"${initialOffsets.physio.size} physio)"
         else
           "starting fresh")
    )

  // ============================================================
  // State diagnostics
  // ============================================================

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

          val input =
            last.input match
              case SpatialInput(e, _, _, _) => s"spatial ts=${e.ts}"
              case PhysioInput(e, _, _, _)  => s"physio ts=${e.ts}"

          val transformMs =
            chunk.map(x => x.tDone - x.tStart).sum

          val fired =
            chunk.map(_.fired.size).sum

          lastLogAt.set(now) *> ZIO.logInfo(
            s"STATE $athleteId $input chunk=${chunk.size} " +
              s"chunkMs=${chunkTime.toMillis} transformMs=$transformMs fired=$fired " +
              s"spatialWindows=${s.spatialAccs.size} physioWindows=${s.physioAccs.size} " +
              s"spatialWm=${s.spatialWatermarks} physioWm=${s.physioWatermarks}"
          )
        }
      yield ()
    }

  // ============================================================
  // Checkpointing
  // ============================================================

  private def maybeSnapshot(
    athleteId: String,
    state: WindowState,
    coordinator: CheckpointCoordinator,
    lastSnapshotAt: Ref[Long],
    eventCount: Ref[Long],
    chunkSize: Int
  ): ZIO[S3, Throwable, Unit] =
    for
      _ <- eventCount.update(_ + chunkSize)

      now  <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      last <- lastSnapshotAt.get

      elapsedMs = math.max(1L, now - last)

      intervalMs <-
        coordinator
          .nextInterval(athleteId, 0L, 0.0)
          .map(_.toMillis)

      _ <- ZIO.when((now - last) >= intervalMs) {
        for
          count <- eventCount.get

          sized <- WindowStateCodec.sizeOf(state).timed
          size   = sized._2

          rate = count.toDouble / elapsedMs * 1000.0

          realIntervalMs <-
            coordinator
              .nextInterval(athleteId, size, rate)
              .map(_.toMillis)

          _ <- ZIO.when((now - last) >= realIntervalMs) {
            for
              // Inspect the actual in-memory state before serialization.
              _ <- ZIO.logInfo(
                s"[STATE-DIAG] athlete=$athleteId " +
                  s"eventsSinceSnapshot=$count " +
                  s"chunkSize=$chunkSize " +
                  s"elapsedMs=$elapsedMs " +
                  s"spatialAccs=${state.spatialAccs.size} " +
                  s"physioAccs=${state.physioAccs.size} " +
                  s"spatialWatermarks=${state.spatialWatermarks} " +
                  s"physioWatermarks=${state.physioWatermarks}"
              )

              offsets <- coordinator.currentOffsets(athleteId)

              saved <- coordinator
                .snapshot(athleteId, state, offsets)
                .timed

              _ <- lastSnapshotAt.set(now)
              _ <- eventCount.set(0L)

              _ <- ZIO.logInfo(
                s"Athlete $athleteId: snapshot taken " +
                  s"(state=$size bytes, rate=$rate ev/s, " +
                  s"events=$count, elapsedMs=$elapsedMs, " +
                  s"sizeOfMs=${sized._1.toMillis}, " +
                  s"saveMs=${saved._1.toMillis})"
              )
            yield ()
          }
        yield ()
      }
    yield ()

  // ============================================================
  // Pipeline: fiber-per-key
  // ============================================================

  private def pipeline(
    config: AppConfig,
    metrics: Metrics,
    coordinator: CheckpointCoordinator,
    spatialAligner: SpatialAligner,
    physioAligner: PhysioAligner,
    alignmentT0Ms: Long
  ): ZStream[Consumer & Producer & S3, Throwable, Nothing] =
    mergedInput(
      config,
      spatialAligner,
      physioAligner,
      alignmentT0Ms
    )
      .tap { input =>
        val (eventType, athleteId, offset) = input match
          case SpatialInput(event, _, _, o) =>
            ("spatial", event.athleteId, o)

          case PhysioInput(event, _, _, o) =>
            ("physio", event.athleteId, o)

        ZIO.when(offset.offset % 5000 == 0) {
          ZIO.logInfo(
            s"[FLOW-DIAG][merged] " +
              s"type=$eventType " +
              s"athlete=$athleteId " +
              s"partition=${offset.partition} " +
              s"offset=${offset.offset}"
          )
        }
      }
      .groupByKey(athleteIdOf) {
        case (athleteId, substream) =>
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
  // S3 layer
  // ============================================================

  private def s3Layer(config: AppConfig): ZLayer[Any, Throwable, S3] =
    zio.s3.live(
      region = Region.of(config.checkpoint.region),
      credentials = AwsBasicCredentials.create(
        config.checkpoint.accessKey,
        config.checkpoint.secretKey
      ),
      uriEndpoint = Some(URI.create(config.checkpoint.endpoint)),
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

      // T0 is established by the PostgreSQL replay scheduler and
      // passed to this application through ALIGNMENT_T0_MS.
      t0 <- System.env("ALIGNMENT_T0_MS").flatMap { value =>
        ZIO
          .fromOption(value.flatMap(_.toLongOption))
          .orElseFail(
            new IllegalStateException(
              "ALIGNMENT_T0_MS is missing or invalid"
            )
          )
      }

      _ <- ZIO.logInfo(s"Using shared alignment T0: $t0")

      spatialAligner = new SpatialAligner
      physioAligner  = new PhysioAligner(t0)

      checkpointPolicy =
        CheckpointPolicy.fixed(config.checkpoint.interval)

      s3 = s3Layer(config)

      storeLayer =
        s3 >>> CheckpointStore.layer(
          config.checkpoint.bucket,
          config.checkpoint.prefix
        )

      store <- ZIO.service[CheckpointStore].provideLayer(storeLayer)

      (coordinator, _offsetsRef) <- CheckpointCoordinator.make(
        store,
        checkpointPolicy,
        config.checkpoint.jobVersion
      )

      serverConfig =
        ZLayer.succeed(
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
          physioAligner,
          t0
        )

      _ <- pipelineStream.runDrain.provideSomeLayer(
        ZLayer.scoped(Consumer.make(consumerSettings)) ++
          ZLayer.scoped(Producer.make(producerSettings)) ++
          s3
      )

      _ <- serverFiber.interrupt
    yield ()).provide(ConfigLoader.live)
