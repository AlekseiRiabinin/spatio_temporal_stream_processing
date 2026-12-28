package cityrover.checkpoint

import zio._
import zio.schema._
import zio.schema.codec.{BinaryCodec, ProtobufCodec}

import cityrover.model.{PhysioEvent, SpatialEvent}
import cityrover.window.{
  PhysioAccumulator,
  SpatialAccumulator,
  WatermarkState,
  WindowState
}


/** Serialization of `WindowState` for checkpointing.
  *
  *   WindowState
  *   ├── spatialAccs: Map[(String, Long), SpatialAccumulator]
  *   │   └── lastEvent: Option[SpatialEvent]
  *   ├── physioAccs: Map[(String, Long), PhysioAccumulator]
  *   │   ├── rPeakTimestamps: Vector[Long]
  *   │   ├── ppgSamples, ecgSamples, accelMagnitudes: Vector[Double]
  *   │   └── lastEvent: Option[PhysioEvent]
  *   ├── spatialWatermarks: WatermarkState
  *   └── physioWatermarks: WatermarkState
  *
  * Schemas are derived with zio-schema and encoded with its Protobuf codec.
  * The wire layout is internal to this job: snapshots are not a
  * cross-language contract.
  *
  * **Compatibility.** A change to the shape of `WindowState` or a nested
  * type can make old snapshots unreadable or wrongly decoded. After such a
  * change, bump `checkpoint.jobVersion` and start with no old checkpoints.
  *
  * **Size.** The raw physio sample vectors dominate the snapshot.
  */
object WindowStateCodec:

  private given Schema[SpatialEvent]       = DeriveSchema.gen[SpatialEvent]
  private given Schema[PhysioEvent]        = DeriveSchema.gen[PhysioEvent]
  private given Schema[SpatialAccumulator] = DeriveSchema.gen[SpatialAccumulator]
  private given Schema[PhysioAccumulator]  = DeriveSchema.gen[PhysioAccumulator]
  private given Schema[WatermarkState]     = DeriveSchema.gen[WatermarkState]
  private given Schema[WindowState]        = DeriveSchema.gen[WindowState]

  /** The Protobuf binary codec for `WindowState`. */
  private val codec: BinaryCodec[WindowState] =
    ProtobufCodec.protobufCodec[WindowState]

  /** Serialize a `WindowState` to bytes. */
  def encode(state: WindowState): Task[Array[Byte]] =
    ZIO.attempt(codec.encode(state).toArray)

  /** Deserialize bytes produced by `encode` for the same state shape. */
  def decode(bytes: Array[Byte]): Task[WindowState] =
    ZIO.fromEither(codec.decode(Chunk.fromArray(bytes)))
      .mapError(err => new IllegalArgumentException(s"Failed to decode WindowState: $err"))

  /** Snapshot size in bytes. This encodes the whole state, so it costs
    * about as much as `encode`.
    */
  def sizeOf(state: WindowState): Task[Long] =
    ZIO.attempt(codec.encode(state).length.toLong)


  def roundTrip(state: WindowState): Task[WindowState] =
    for
      bytes    <- encode(state)
      restored <- decode(bytes)
      _        <- ZIO.when(restored != state)(
                    ZIO.fail(
                      new IllegalStateException(
                        "WindowState round-trip produced a different state"
                      )
                    )
                  )
    yield restored
