import sbtprotoc.ProtocPlugin.autoImport.*
import scalapb.compiler.Version.scalapbVersion

// ============================================================
// CityRover Spatial JSON → Protobuf Kafka Connect Plugin
//
// Converts the rover-simulator's JSON (`rover-telemetry-raw`)
// to Telemetry protobuf for the transform job's spatial stream.
//
// Maps the simulator's `roverId` (rover-1..rover-N) to one of the
// 19 Wrist PPG session IDs (s1_high_resistance_bike, s1_walk, ...),
// so the spatial stream's athleteId matches the physio stream's
// athleteId and the keyed stream-stream join in feature-transform-zio
// fires.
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

    name := "spatial-json-protobuf-connect",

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

      // Jackson (the rover-simulator's JSON is parsed via Jackson)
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
    // Generates Telemetry (and the other messages in the shared
    // telemetry.proto) from src/main/protobuf/telemetry.proto. The
    // task only uses Telemetry — the other messages are generated
    // but unused (harmless).
    // ========================================================

    Compile / PB.targets := Seq(
      scalapb.gen() -> (Compile / sourceManaged).value
    ),

    // ========================================================
    // Assembly
    // ========================================================

    assembly / assemblyJarName :=
      "spatial-json-protobuf-connect-assembly-0.1.0.jar",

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
