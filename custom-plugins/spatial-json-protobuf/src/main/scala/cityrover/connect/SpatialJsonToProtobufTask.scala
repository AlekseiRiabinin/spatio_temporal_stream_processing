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
  * **Mapping:** `JsonToSpatialTelemetry.parse` maps `rover-1`..`rover-19`
  * one-to-one onto the 19 Wrist PPG session IDs.
  *
  * **Filtering:** records that still carry a `rover-N` ID after parsing
  * (e.g. `rover-20` and above) have no session and are NOT forwarded.
  * The simulator can therefore keep running more than 19 rovers.
  *
  * **Keying:** forwarded records are keyed by `data.roverId` (the
  * session ID), not by the incoming `record.key()`, so that the spatial
  * and physio streams share the same join key.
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

      // Unmapped rovers (rover-20 and above) are not forwarded
      if (!data.roverId.startsWith("rover-")) {
        val protobufBytes =
          SpatialTelemetryProtobufEncoder.encode(data)

        producer.send(
          new ProducerRecord[String, Array[Byte]](
            outputTopic,
            data.roverId,
            protobufBytes
          )
        )
      }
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
