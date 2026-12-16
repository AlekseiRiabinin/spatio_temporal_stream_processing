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


/** Kafka Connect sink task that converts the JDBC Source Connector's
  * JSON (the Wrist PPG `athlete_telemetry` rows) to `PhysioTelemetry`
  * protobuf and produces it to the `physio-telemetry-protobuf` topic.
  *
  * The mirror of the spatial plugin's `JsonToProtobufTask`.
  *
  * The `put(Collection[SinkRecord])` receives the records from the
  * input topic (the JDBC connector's output), parses each JSON with
  * `JsonToPhysioTelemetry.parse`, encodes the `PhysioData` with
  * `PhysioTelemetryProtobufEncoder.encode`, and produces the protobuf
  * bytes to the output topic.
  *
  * **Keying:** the produced record is ALWAYS keyed by
  * `physio.athleteId` (the JSON's `record_id`, e.g. `"s1_walk"`), NOT
  * by the incoming `record.key()`. The JDBC Source Connector's
  * `record.key()` for `mode=incrementing` is the `id` column (e.g.
  * `"123"`), which is not the athlete/session identifier — keying by it
  * would break the transform job's keyed stream–stream join, which
  * requires both the spatial and physio streams to be co-partitioned by
  * `athleteId`. The spatial plugin applies the same rename
  * (`roverId` → `athleteId`) and the same keying.
  */
final class PhysioJsonToProtobufTask extends SinkTask {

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

      val physio = JsonToPhysioTelemetry.parse(json) match {

        case Right(value) =>
          value

        case Left(error) =>
          throw new ConnectException(
            s"Failed to parse physio JSON from topic " +
              s"'${record.topic()}': $error"
          )
      }

      val protobufBytes =
        PhysioTelemetryProtobufEncoder.encode(physio)

      // Always key by athleteId (the JSON's record_id), never by the
      // incoming record.key() — the JDBC connector's key is the
      // incrementing `id` column, not the athlete/session identifier.
      val key: String = physio.athleteId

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
