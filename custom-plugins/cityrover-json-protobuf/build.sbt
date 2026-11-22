import sbtprotoc.ProtocPlugin.autoImport.*
import scalapb.compiler.Version.scalapbVersion

// ============================================================
// CityRover JSON → Protobuf Kafka Connect Plugin
// ============================================================

// Scala 3.3 LTS supports JDK 8/11 targets (unlike 3.8+, which require JDK 17+).
// See: https://docs.scala-lang.org/overviews/jdk-compatibility/overview.html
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
// The confluentinc/cp-kafka-connect:7.6.0 container runs on Java 11.
lazy val targetJava = "11"

// ============================================================
// Project
// ============================================================

lazy val root = (project in file("."))
  .settings(

    name := "cityrover-json-protobuf-connect",

    // ========================================================
    // Compiler targets (build on JDK 25, run on the worker's JVM)
    // ========================================================

    scalacOptions ++= Seq(
      "-release", targetJava,
      // Silence warnings coming from ScalaPB-generated sources only
      "-Wconf:src=.*src_managed.*:silent"
    ),
    javacOptions ++= Seq("--release", targetJava),

    // ========================================================
    // Dependencies
    // ========================================================

    libraryDependencies ++= Seq(

      // Kafka Connect API
      "org.apache.kafka" % "connect-api" % connectVersion % Provided,
      "org.apache.kafka" % "connect-transforms" % connectVersion % Provided,

      // Kafka client
      "org.apache.kafka" % "kafka-clients" % kafkaVersion % Provided,

      // Jackson
      "com.fasterxml.jackson.core" % "jackson-databind" % jacksonVersion,

      // Protobuf
      "com.google.protobuf" % "protobuf-java" % protobufVersion,

      // ScalaPB runtime (version comes from the compiler plugin in plugins.sbt)
      "com.thesamet.scalapb" %% "scalapb-runtime" % scalapbVersion % "protobuf",

      // Tests
      "org.scalatest" %% "scalatest" % scalatestVersion % Test
    ),

    // ========================================================
    // ScalaPB code generation
    // ========================================================

    Compile / PB.targets := Seq(
      scalapb.gen() -> (Compile / sourceManaged).value
    ),

    // ========================================================
    // Assembly
    // ========================================================

    assembly / assemblyMergeStrategy := {

      // Kafka Connect plugin discovery
      case PathList("META-INF", "services", _*) =>
        MergeStrategy.concat

      // Standard metadata
      case PathList("META-INF", _*) =>
        MergeStrategy.discard

      case _ =>
        MergeStrategy.first
    }
  )
