package cityrover.metrics

import zio._
import zio.metrics.{Metric, MetricKeyType, MetricLabel}

import cityrover.util.MetricsConfig


/** Latency histograms and counters for feature-transform-zio.
  *
  * Mirrors the metric surface of the Flink `LatencyMetrics`, adapted to
  * the two-stream design:
  *   - kafka_to_zio_ms   : t_src_ms - t1_ms
  *   - queue_ms          : t_transform_start_ms - t_src_ms
  *   - transform_ms      : t_transform_done_ms - t_transform_start_ms
  *   - emit_ms           : t_sink_enqueue_ms - t_transform_done_ms
  *   - latency_ms        : t_sink_enqueue_ms - t1_ms
  *
  * Plus a `dropped_half_pairs_total` counter for the two-stream join's
  * idleness drop path (windows where only one side ever arrived).
  *
  * ZIO metrics are global and name-keyed; registration happens implicitly
  * on first use. The Prometheus connector in `Main` reads them at scrape
  * time. There is no per-subtask registry like Flink's RuntimeContext.
  *
  * Labels:
  *   - `namespace`: distinguishes this job from the Flink one
  *     (e.g. "cityrover_transform_zio").
  *   - `subgroup`: the pipeline stage (e.g. "transform").
  *   - `stream`: "spatial" or "physio" — lets dashboards compare the
  *     two streams' latencies, which differ in rate and event time.
  */
object LatencyMetrics:

  /** Build the histogram boundaries from the config.
    *
    * `MetricKeyType.Histogram.Boundaries` lives directly under
    * `zio.metrics`, not nested inside `Metric`.
    *
    * `fromChunk` appends `Double.MaxValue` automatically, so the
    * resulting boundaries always satisfy the invariant that the last
    * bucket captures everything.
    */
  def boundaries(config: MetricsConfig): MetricKeyType.Histogram.Boundaries =
    val buckets = config.buckets
    if buckets.isEmpty then
      MetricKeyType.Histogram.Boundaries.exponential(0.5, 2.0, 12)
    else
      MetricKeyType.Histogram.Boundaries.fromChunk(buckets)

  /** Attach namespace + subgroup + stream labels to a histogram. */
  private def tagHistogram(
    m: Metric.Histogram[Double],
    config: MetricsConfig,
    subgroup: String,
    stream: String
  ): Metric.Histogram[Double] =
    m.tagged(
      MetricLabel("namespace", config.namespace),
      MetricLabel("subgroup", subgroup),
      MetricLabel("stream", stream)
    )

  // ---------------------------------------------------------------------------
  // Histograms — one per latency stage.
  //
  // `Metric.Histogram[Double]` is the type alias for
  // `Metric[MetricKeyType.Histogram, Double, MetricState.Histogram]`.
  // Defs, not vals: boundaries depend on config, so callers build them
  // once in Main and reuse the resulting values.
  //
  // Each `stream` parameter is "spatial" or "physio". The same histogram
  // name is used for both; the `stream` label separates the series in
  // Prometheus.
  // ---------------------------------------------------------------------------

  def kafkaToZioMs(
    config: MetricsConfig,
    subgroup: String,
    stream: String
  ): Metric.Histogram[Double] =
    tagHistogram(
      Metric.histogram("kafka_to_zio_ms", boundaries(config)),
      config, subgroup, stream
    )

  def queueMs(
    config: MetricsConfig,
    subgroup: String,
    stream: String
  ): Metric.Histogram[Double] =
    tagHistogram(
      Metric.histogram("queue_ms", boundaries(config)),
      config, subgroup, stream
    )

  def transformMs(
    config: MetricsConfig,
    subgroup: String,
    stream: String
  ): Metric.Histogram[Double] =
    tagHistogram(
      Metric.histogram("transform_ms", boundaries(config)),
      config, subgroup, stream
    )

  def emitMs(
    config: MetricsConfig,
    subgroup: String,
    stream: String
  ): Metric.Histogram[Double] =
    tagHistogram(
      Metric.histogram("emit_ms", boundaries(config)),
      config, subgroup, stream
    )

  def latencyMs(
    config: MetricsConfig,
    subgroup: String,
    stream: String
  ): Metric.Histogram[Double] =
    tagHistogram(
      Metric.histogram("latency_ms", boundaries(config)),
      config, subgroup, stream
    )

  // ---------------------------------------------------------------------------
  // Counters — observability of the join buffer's drop path.
  //
  // `Metric.Counter[Long]` is the type alias for
  // `Metric[MetricKeyType.Counter, Long, MetricState.Counter]`.
  // ---------------------------------------------------------------------------

  /** Windows dropped because only one stream ever arrived.
    *
    * A window fires only when both the spatial and physio accumulators
    * have data AND the join watermark has crossed. If one stream goes
    * silent (no events for `idlenessMs`), `EventTimeWindow.tickIdle`
    * advances the watermarks and drops the half-pair — it can't produce
    * a complete `EnrichedAthleteEvent`. This counter tracks those drops.
    *
    * A growing `dropped_half_pairs_total` is a signal that one stream
    * is lagging or has stopped, which is exactly the condition the
    * join buffer's adaptive checkpoint policy should react to.
    */
  def droppedHalfPairs(
    config: MetricsConfig,
    subgroup: String
  ): Metric.Counter[Long] =
    Metric.counter("dropped_half_pairs_total")
      .tagged(
        MetricLabel("namespace", config.namespace),
        MetricLabel("subgroup", subgroup)
      )
