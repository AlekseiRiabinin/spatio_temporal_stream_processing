import sbtprotoc.ProtocPlugin.autoImport.*
import scalapb.compiler.Version.scalapbVersion

// ============================================================
// CityRover JSON → Protobuf Kafka Connect Plugin
// ============================================================

ThisBuild / scalaVersion := "3.9.0"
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
// Change to 21 or 25 if your worker uses that JVM.
lazy val targetJava = "17"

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
