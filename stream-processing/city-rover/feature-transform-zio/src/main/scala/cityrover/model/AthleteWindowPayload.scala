package cityrover.model


/** Domain representation of the spatial / motion window aggregates.
  *
  * Produced by `WindowAggregator.resultSpatial(acc, windowEndTs)` when a
  * window fires. Mirrors the `cityrover.telemetry.AthleteWindowFeatures`
  * proto message field-for-field; `toProtobuf` in `EnrichedEvent.scala`
  * copies each field directly.
  *
  * Field semantics:
  *
  *   speedAvg / speedStd / speedMax / speedMin
  *     Speed statistics over the window (m/s).
  *
  *   accelerationAvg
  *     Mean per-event speed delta (m/s per event, not per second).
  *     Matches the previous pipeline's formula — the timescale is not
  *     applied because the simulator's event rate is not guaranteed to
  *     be uniform. The aggregate is a relative motion signal, not a
  *     physical acceleration.
  *
  *   jerkAvg
  *     Mean per-event change in acceleration (m/s per event²). Same
  *     timescale caveat.
  *
  *   turnRateAvg
  *     Mean absolute per-event heading change (degrees per event).
  *
  *   headingChange
  *     |last heading − first heading| over the window (degrees).
  *     Distinct from `turnRateAvg`, which is the mean of the absolute
  *     per-event changes.
  *
  *   stopsCount
  *     Number of events with speed < 0.5 m/s (the "stopped" threshold).
  *
  *   distance
  *     Sum of haversine distances between consecutive events (meters).
  *
  *   idleRatio
  *     stopsCount / eventCount, in [0, 1]. The fraction of the window
  *     where the athlete was stationary.
  *
  *   updatedAt
  *     Event-time window boundary in epoch-ms. Mirrors `windowEndTs`;
  *     the writer uses it to bind the per-row Cassandra
  *     `updated_at` column without re-reading the envelope.
  *
  * All fields are non-optional. The window aggregator always produces a
  * complete payload — an empty window (zero events) never fires, so the
  * aggregate is always over at least one event. The `Option`s are in the
  * accumulators (for `prevSpeed`, `prevHeading`, etc.), not in the
  * payload.
  */
final case class AthleteWindowPayload(
  speedAvg: Double,
  speedStd: Double,
  speedMax: Double,
  speedMin: Double,
  accelerationAvg: Double,
  jerkAvg: Double,
  turnRateAvg: Double,
  headingChange: Double,
  stopsCount: Int,
  distance: Double,
  idleRatio: Double,
  updatedAt: Long
)
