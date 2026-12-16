import sbtprotoc.ProtocPlugin.autoImport.*
import scalapb.compiler.Version.scalapbVersion

// ============================================================
// CityRover Physio JSON → Protobuf Kafka Connect Plugin
//
// Converts the JDBC Source Connector's JSON (the Wrist PPG
// athlete_telemetry rows) to PhysioTelemetry protobuf for the
// transform job's physiological stream.
// ============================================================

// Scala 3.3 LTS supports JDK 8/11 targets (the cp-kafka-connect:7.6.0
// worker runs on Java 11).
ThisBuild / scalaVersion := "3.3.8"
ThisBuild / version      := "0.1.0"
ThisBuild / organization := "cityrover.kafka.connect"

// ============================================================
// Dependency versions
// ============================================================

lazy val kafkaVersion     = "3.7.0"
lazy val connectVersion   = "3.7.0"
lazy val jacksonVersion   = "2.17.2"
lazy val protobufVersion  = "3.25.3"
lazy val scalatestVersion = "3.2.19"

// Java version of the Kafka Connect worker that will run the plugin.
// confluentinc/cp-kafka-connect:7.6.0 runs on Java 11.
lazy val targetJava = "11"

// ============================================================
// Project
// ============================================================

lazy val root = (project in file("."))
  .settings(

    name := "physio-json-protobuf-connect",

    // ========================================================
    // Compiler targets (build on JDK 25, run on the worker's JVM)
    // ========================================================

    scalacOptions ++= Seq(
      "-release", targetJava,
      // Silence warnings from ScalaPB-generated sources only
      "-Wconf:src=.*src_managed.*:silent"
    ),
    javacOptions ++= Seq("--release", targetJava),

    // ========================================================
    // Dependencies
    // ========================================================

    libraryDependencies ++= Seq(

      // Kafka Connect API (provided by the worker)
      "org.apache.kafka" % "connect-api" % connectVersion % Provided,
      "org.apache.kafka" % "connect-transforms" % connectVersion % Provided,

      // Kafka client (provided by the worker)
      "org.apache.kafka" % "kafka-clients" % kafkaVersion % Provided,

      // Jackson (the JDBC connector's JSON is parsed via Jackson)
      "com.fasterxml.jackson.core" % "jackson-databind" % jacksonVersion,

      // Protobuf
      "com.google.protobuf" % "protobuf-java" % protobufVersion,

      // ScalaPB runtime (version from the compiler plugin in plugins.sbt)
      "com.thesamet.scalapb" %% "scalapb-runtime" % scalapbVersion % "protobuf",

      // Tests
      "org.scalatest" %% "scalatest" % scalatestVersion % Test
    ),

    // ========================================================
    // ScalaPB code generation
    //
    // Generates Telemetry, PhysioTelemetry, EnrichedTelemetryEvent,
    // WindowType, etc. from the shared telemetry.proto. The task
    // only uses PhysioTelemetry — the other messages are generated
    // but unused (harmless).
    // ========================================================

    Compile / PB.targets := Seq(
      scalapb.gen() -> (Compile / sourceManaged).value
    ),

    // ========================================================
    // Assembly
    // ========================================================

    assembly / assemblyJarName :=
      "physio-json-protobuf-connect-assembly-0.1.0.jar",

    assembly / assemblyMergeStrategy := {

      // Kafka Connect plugin discovery (the META-INF/services files
      // list the Connector and Task classes)
      case PathList("META-INF", "services", _*) =>
        MergeStrategy.concat

      // Standard metadata
      case PathList("META-INF", _*) =>
        MergeStrategy.discard

      case _ =>
        MergeStrategy.first
    }
  )
