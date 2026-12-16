package cityrover.connect

import cityrover.telemetry.{PhysioTelemetry => ProtoPhysioTelemetry}


object PhysioTelemetryProtobufEncoder {

  def encode(physio: PhysioData): Array[Byte] = {

    val proto = ProtoPhysioTelemetry(
      athleteId = physio.athleteId,
      ts = physio.ts,
      isRPeak = physio.isRPeak,
      chestEcg = physio.chestEcg,
      wristPpg = physio.wristPpg,
      lowNoiseAccelX = physio.lowNoiseAccelX,
      lowNoiseAccelY = physio.lowNoiseAccelY,
      lowNoiseAccelZ = physio.lowNoiseAccelZ,
      wideRangeAccelX = physio.wideRangeAccelX,
      wideRangeAccelY = physio.wideRangeAccelY,
      wideRangeAccelZ = physio.wideRangeAccelZ,
      gyroX = physio.gyroX,
      gyroY = physio.gyroY,
      gyroZ = physio.gyroZ
    )

    proto.toByteArray
  }
}
