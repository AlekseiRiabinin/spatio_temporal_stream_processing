package cityrover.connect

import org.apache.kafka.clients.producer.{
  KafkaProducer,
  ProducerConfig,
  ProducerRecord
}
import org.apache.kafka.common.serialization.{
  ByteArraySerializer,
  StringSerializer
}
import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.sink.{SinkRecord, SinkTask}

import java.util
import scala.compiletime.uninitialized
import scala.jdk.CollectionConverters.*


/** Kafka Connect sink task that converts the rover-simulator's JSON
  * (`rover-telemetry-raw`) to `SpatialTelemetry` protobuf and produces
  * it to the `rover-telemetry-protobuf` topic.
  *
  * The mirror of the physio plugin's `PhysioJsonToProtobufTask`.
  *
  * The `put(Collection[SinkRecord])` receives the records from the
  * input topic (the simulator's output), parses each JSON with
  * `JsonToSpatialTelemetry.parse`, maps the simulator's `rover-N` to
  * one of the 19 Wrist PPG session IDs (inside `parse`), encodes the
  * `SpatialData` with `SpatialTelemetryProtobufEncoder.encode`, and
  * produces the protobuf bytes to the output topic.
  *
  * **Keying:** the produced record is ALWAYS keyed by
  * `data.roverId` — which, after `JsonToSpatialTelemetry`'s
  * `mapRoverToSession`, is one of the 19 session IDs
  * (`s1_high_resistance_bike`, `s1_walk`, ...), NOT the simulator's
  * `rover-N` and NOT the incoming `record.key()`. The simulator's
  * Kafka key is its `roverId` (e.g. `"rover-1"`), which is not the
  * join key — keying by it would break the transform job's keyed
  * stream–stream join, which requires both the spatial and physio
  * streams to be co-partitioned by `athleteId` (the session ID). The
  * physio plugin applies the same keying (key by the mapped
  * `athleteId`, not by `record.key()`).
  */
final class SpatialJsonToProtobufTask extends SinkTask {

  private var producer: KafkaProducer[String, Array[Byte]] = uninitialized
  private var outputTopic: String = uninitialized

  override def start(props: util.Map[String, String]): Unit = {

    outputTopic = props.get("output.topic")

    if (outputTopic == null || outputTopic.trim.isEmpty) {
      throw new ConnectException(
        "Missing required configuration: output.topic"
      )
    }

    val producerProps = new util.HashMap[String, Object]()

    producerProps.put(
      ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
      props.getOrDefault("bootstrap.servers", "kafka-1:19092")
    )

    producerProps.put(
      ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
      classOf[StringSerializer]
    )

    producerProps.put(
      ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
      classOf[ByteArraySerializer]
    )

    producer = new KafkaProducer[String, Array[Byte]](producerProps)
  }

  override def put(records: util.Collection[SinkRecord]): Unit = {

    records.asScala.foreach { record =>

      if (record.value() == null) {
        throw new ConnectException(
          s"Null value received from topic '${record.topic()}'"
        )
      }

      val json = record.value() match {
        case value: String =>
          value

        case value =>
          throw new ConnectException(
            s"Expected String JSON value but received " +
              s"${value.getClass.getName} " +
              s"from topic '${record.topic()}'"
          )
      }

      val data = JsonToSpatialTelemetry.parse(json) match {

        case Right(value) =>
          value

        case Left(error) =>
          throw new ConnectException(
            s"Failed to parse spatial JSON from topic " +
              s"'${record.topic()}': $error"
          )
      }

      val protobufBytes =
        SpatialTelemetryProtobufEncoder.encode(data)

      // Always key by roverId — after JsonToSpatialTelemetry's
      // mapRoverToSession, this is one of the 19 Wrist PPG session
      // IDs (not the simulator's rover-N, and not record.key()).
      val key: String = data.roverId

      val producerRecord =
        new ProducerRecord[String, Array[Byte]](
          outputTopic,
          key,
          protobufBytes
        )

      producer.send(producerRecord)
    }

    producer.flush()
  }

  override def stop(): Unit = {

    if (producer != null) {
      producer.close()
      producer = null
    }
  }

  override def version(): String =
    "0.1.0"
}
