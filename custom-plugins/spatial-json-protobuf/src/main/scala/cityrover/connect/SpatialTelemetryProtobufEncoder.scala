package cityrover.connect

import cityrover.telemetry.{SpatialTelemetry => ProtoSpatialTelemetry}


object SpatialTelemetryProtobufEncoder {

  def encode(data: SpatialData): Array[Byte] = {

    val proto = ProtoSpatialTelemetry(
      roverId = data.roverId,   // carries the session ID (mapped from rover-N)
      ts      = data.ts,
      lat     = data.lat,
      lon     = data.lon,
      speed   = data.speed,
      heading = data.heading,
      edgeId  = data.edgeId,
      routeId = data.routeId
    )

    proto.toByteArray
  }
}
