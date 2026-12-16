package cityrover.connect

import org.apache.kafka.common.config.ConfigDef
import org.apache.kafka.connect.connector.Task
import org.apache.kafka.connect.sink.SinkConnector

import java.util
import scala.compiletime.uninitialized


/** Kafka Connect sink connector that converts the JDBC Source
  * Connector's JSON (the Wrist PPG `athlete_telemetry` rows) to
  * `PhysioTelemetry` protobuf and produces it to the
  * `physio-telemetry-protobuf` topic.
  *
  * The mirror of `JsonToProtobufConnector` (the spatial plugin's sink
  * connector). The `SinkConnector` shape: the Connect worker delivers
  * records from the input topic to the `PhysioJsonToProtobufTask` via
  * `put(Collection[SinkRecord])`; the task parses each JSON, encodes
  * `PhysioTelemetry`, and produces to the output topic.
  *
  * The input topic is the JDBC connector's output
  * (`athlete-physio-raw-athlete_telemetry`); the output topic is
  * `physio-telemetry-protobuf`. The transform job's
  * `Consumer.streamPhysio` consumes the output topic and parses
  * `PhysioTelemetry`.
  */
class PhysioJsonToProtobufConnector extends SinkConnector {

  private var props: util.Map[String, String] = uninitialized

  override def start(props: util.Map[String, String]): Unit = {
    this.props = props
  }

  override def taskClass(): Class[? <: Task] = {
    classOf[PhysioJsonToProtobufTask]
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
    PhysioJsonToProtobufConnector.CONFIG_DEF
  }

  override def version(): String = {
    PhysioJsonToProtobufConnector.VERSION
  }
}

object PhysioJsonToProtobufConnector {

  val VERSION = "0.1.0"

  val CONFIG_DEF: ConfigDef =
    new ConfigDef()
      .define(
        "output.topic",
        ConfigDef.Type.STRING,
        ConfigDef.Importance.HIGH,
        "The Kafka topic to produce the PhysioTelemetry protobuf to."
      )
}
