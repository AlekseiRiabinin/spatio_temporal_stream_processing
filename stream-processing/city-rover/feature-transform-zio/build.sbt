import sbtassembly.AssemblyPlugin.autoImport.*
import sbtassembly.MergeStrategy

import scalapb.compiler.Version.scalapbVersion


// =============================================================================
// feature-transform-zio
//
// Consumes two raw protobuf streams from Kafka (spatial + physio),
// joins them by athleteId + windowEndTs over a single tumbling
// event-time window, computes the spatial and physiological aggregates
// per window, and produces one EnrichedTelemetryEvent per window
// firing to the enriched topic (key = athleteId).
//
// Time-base alignment: the physio stream carries session-relative
// milliseconds (`time_sec * 1000`). The PhysioAligner maps it to
// epoch-ms using T0 (the first spatial event's ts) plus a per-athlete
// session offset (`alignment.sessionOffsets`).
//
// Checkpointing: each athlete's WindowState is snapshotted to a
// MinIO/S3 bucket (per the per-fiber checkpointing design). The
// CheckpointCoordinator uses the checkpoint.* config to build the
// store and policy. The S3 client is built ONCE at the top of the
// run and shared across all athletes' fibers.
//
// The single-window design: one EnrichedTelemetryEvent shape
// (spatial + physio) — no four-window (5s/30s/1m/5m) hierarchy.
// =============================================================================


ThisBuild / scalaVersion := "3.9.0"
ThisBuild / javacOptions ++= Seq("--release", "25")


lazy val root = (project in file("."))
  .settings(
    name := "feature-transform-zio",
    version := "0.1.0-SNAPSHOT",

    // ---- Assembly ----
    assembly / mainClass := Some("cityrover.Main"),

    assembly / assemblyJarName :=
      "feature-transform-zio-assembly-0.1.0-SNAPSHOT.jar",

    assembly / assemblyOption ~= (_.withIncludeScala(true)),

    // ---- ScalaPB ----
    // Generates SpatialTelemetry, PhysioTelemetry, EnrichedTelemetryEvent,
    // SpatialWindowFeatures, PhysioWindowFeatures from telemetry.proto.
    // The transform job uses all of them (the raw messages for the two
    // Consumer streams, the enriched + the window payloads for the
    // Producer).
    Compile / PB.targets := Seq(
      scalapb.gen(
        flatPackage = true,
        scala3Sources = scalaBinaryVersion.value == "3"
      ) -> (Compile / sourceManaged).value / "scalapb"
    ),

    // ---- Dependencies ----
    libraryDependencies ++= Seq(
      // ZIO core and streams
      "dev.zio" %% "zio" % "2.1.27",
      "dev.zio" %% "zio-streams" % "2.1.27",

      // Kafka integration (the two-topic consumer + the enriched producer)
      "dev.zio" %% "zio-kafka" % "3.0.0",

      // S3 / MinIO integration (the checkpoint store — the per-athlete
      // WindowState snapshots in cityrover-checkpoints/transform/)
      "dev.zio" %% "zio-s3" % "0.4.5",

      // Configuration
      "dev.zio" %% "zio-config" % "4.0.0",
      "dev.zio" %% "zio-config-typesafe" % "4.0.0",
      "dev.zio" %% "zio-config-magnolia" % "4.0.0",

      // Prometheus metrics (the LatencyMetrics histograms on :9084)
      "dev.zio" %% "zio-metrics-connectors-prometheus" % "2.5.4",

      // HTTP server (for the Prometheus /metrics endpoint on :9084)
      "dev.zio" %% "zio-http" % "3.11.6",

      // ScalaPB runtime (the parseFrom / toByteArray for the raw and
      // enriched messages)
      "com.thesamet.scalapb" %% "scalapb-runtime" %
        scalapbVersion % "protobuf",

      // Logging
      "ch.qos.logback" % "logback-classic" % "1.5.18"
    ),

    // ---- Assembly merge strategy ----
    assembly / assemblyMergeStrategy := {

      case PathList("META-INF", "MANIFEST.MF") =>
        MergeStrategy.discard

      case PathList("META-INF", "services", _*) =>
        MergeStrategy.filterDistinctLines

      // Discard signature files invalidated by assembling the JAR.
      case PathList("META-INF", xs @ _*)
          if xs.exists(x =>
            x.endsWith(".SF") ||
            x.endsWith(".DSA") ||
            x.endsWith(".RSA") ||
            x.endsWith(".EC")
          ) =>
        MergeStrategy.discard

      // Netty jars ship duplicate version metadata; pick one.
      case PathList("META-INF", "io.netty.versions.properties") =>
        MergeStrategy.first

      // INDEX.LIST is an optimization hint; safe to discard.
      case PathList("META-INF", "INDEX.LIST") =>
        MergeStrategy.discard

      // module-info.class files conflict across multi-release jars.
      case "module-info.class" =>
        MergeStrategy.discard
      case PathList("META-INF", "versions", _, "module-info.class") =>
        MergeStrategy.discard

      // Scala 3's scala-library and unroll-annotation both ship
      // scala/annotation/unroll.*
      case PathList("scala", "annotation", _*) =>
        MergeStrategy.first

      case "reference.conf" =>
        MergeStrategy.concat

      case "application.conf" =>
        MergeStrategy.concat

      case x if x.endsWith(".proto") =>
        MergeStrategy.deduplicate

      // Catch-all: first wins instead of erroring on differing contents.
      case x =>
        MergeStrategy.first
    },

    // ---- Runtime (local `sbt run` only — the container uses the Dockerfile's ENTRYPOINT) ----
    Compile / run / mainClass := Some("cityrover.Main"),

    run / fork := true,

    run / javaOptions ++= Seq(
      "-Xmx2G",
      "-XX:+UseG1GC"
    )
  )
