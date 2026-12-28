package cityrover.alignment

import cityrover.model.PhysioEvent


/**
 * Maps session-relative physiological timestamps to epoch-ms.
 *
 * The physiological stream (`physio-telemetry-protobuf`) carries
 * session-relative timestamps in milliseconds.
 *
 * T0 is established externally by the PostgreSQL replay schedule
 * and supplied through ALIGNMENT_T0_MS.
 *
 * For each event:
 *
 *   alignedTs = T0 + nativeTs
 *
 * Session offsets are not required because PostgreSQL now schedules
 * all physiological sessions against the same T0.
 */
final class PhysioAligner(t0: Long):

  def align(event: PhysioEvent): PhysioEvent =
    event.copy(ts = t0 + event.ts)
