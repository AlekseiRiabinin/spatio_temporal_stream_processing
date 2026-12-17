package cityrover.connect

import org.apache.kafka.common.config.ConfigDef
import org.apache.kafka.connect.connector.Task
import org.apache.kafka.connect.sink.SinkConnector

import java.util
import scala.compiletime.uninitialized


/** Kafka Connect sink connector that converts the rover-simulator's
  * JSON (`rover-telemetry-raw`) to `SpatialTelemetry` protobuf and
  * produces it to the `rover-telemetry-protobuf` topic.
  *
  * The mirror of `PhysioJsonToProtobufConnector` (the physio plugin's
  * sink connector). The `SinkConnector` shape: the Connect worker
  * delivers records from the input topic to the
  * `SpatialJsonToProtobufTask` via `put(Collection[SinkRecord])`; the
  * task parses each JSON, maps the simulator's `rover-N` to one of
  * the 19 Wrist PPG session IDs (so the spatial stream's `athleteId`
  * matches the physio stream's `athleteId`), encodes `SpatialTelemetry`,
  * and produces to the output topic.
  *
  * The input topic is the rover-simulator's output (`rover-telemetry-raw`);
  * the output topic is `rover-telemetry-protobuf`. The transform job's
  * `Consumer.streamSpatial` consumes the output topic and parses
  * `SpatialTelemetry`.
  */
class SpatialJsonToProtobufConnector extends SinkConnector {

  private var props: util.Map[String, String] = uninitialized

  override def start(props: util.Map[String, String]): Unit = {
    this.props = props
  }

  override def taskClass(): Class[? <: Task] = {
    classOf[SpatialJsonToProtobufTask]
  }

  override def taskConfigs(
    maxTasks: Int
  ): util.List[util.Map[String, String]] = {

    val configs =
      new util.ArrayList[util.Map[String, String]](maxTasks)

    var i = 0
    while (i < maxTasks) {
      configs.add(new util.HashMap[String, String](props))
      i += 1
    }

    configs
  }

  override def stop(): Unit = {
    props = null
  }

  override def config(): ConfigDef = {
    SpatialJsonToProtobufConnector.CONFIG_DEF
  }

  override def version(): String = {
    SpatialJsonToProtobufConnector.VERSION
  }
}

object SpatialJsonToProtobufConnector {

  val VERSION = "0.1.0"

  val CONFIG_DEF: ConfigDef =
    new ConfigDef()
      .define(
        "output.topic",
        ConfigDef.Type.STRING,
        ConfigDef.Importance.HIGH,
        "The Kafka topic to produce the SpatialTelemetry protobuf to."
      )
}
