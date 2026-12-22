package cityrover.cassandra

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.config.{DefaultDriverOption, DriverConfigLoader}
import com.datastax.oss.driver.api.core.config.DriverOption
import zio._

import java.net.InetSocketAddress
import java.time.Duration

import cityrover.util.{AppConfig, CassandraConfig}


/** Cassandra session management.
  *
  * Two layers:
  *   - `bootstrap` — no keyspace; used only to run the DDL (CREATE
  *     KEYSPACE / CREATE TABLE). Short-lived — the scope closes the
  *     session after the DDL completes.
  *   - `runtime`   — with keyspace; used by `CassandraSink` for the
  *     lifetime of the job. Scoped — closed on shutdown.
  *
  * **Ordering:** the `runtime` session binds the keyspace
  * (`withKeyspace(cfg.keyspace)`) — the driver fails to connect if the
  * keyspace doesn't exist. The `CassandraSchema` layer (which uses the
  * `bootstrap` session to CREATE KEYSPACE / CREATE TABLE) must complete
  * **before** the `runtime` session is opened. The `Main` composes the
  * layers accordingly (e.g. `CassandraSchema.layer >>> CassandraSession.runtime`
  * or `CassandraSchema.initialize` runs, then `CassandraSession.runtime`).
  *
  * **Driver tuning:** the `CassandraDriverConfig` (requestTimeoutSeconds,
  * maxRequestsPerConnection, consistency) is applied via the driver
  * config loader:
  *   - requestTimeout — `basic.request.timeout` (the per-statement timeout)
  *   - maxRequestsPerConnection — `advanced.connection.max-requests-per-connection`
  *   - consistency — the write consistency is applied at the **statement**
  *     level (`BoundStatement.setConsistencyLevel`) by the sink, not at
  *     the session level (the driver's `basic.request.consistency` can
  *     be set — but the sink's per-statement `setConsistencyLevel` is
  *     the explicit, per-write control).
  *
  * The driver's `CqlSession` is thread-safe and should be created once
  * per JVM (or once per sink writer subtask), not per request. Both
  * layers reflect that: `bootstrap` is short-lived, `runtime` lives as
  * long as the scope that provides it.
  */
object CassandraSession:

  /** Short-lived session used to create the keyspace and table.
    *
    * Opened once at startup. The caller is expected to run
    * `CassandraSchema.initialize` inside the scope, then let the scope
    * close the session. Do NOT hand this session to the sink — it has
    * no keyspace bound, so unqualified table names fail.
    */
  val bootstrap: ZLayer[AppConfig, Throwable, CqlSession] =
    ZLayer.scoped {
      for
        cfg <- ZIO.service[AppConfig]
        session <- ZIO.acquireRelease(
          ZIO.attempt(openSession(cfg.cassandra, withKeyspace = false))
        )(s => ZIO.attempt(s.close()).orDie)
      yield session
    }

  /** Long-lived runtime session, bound to the configured keyspace.
    *
    * Provided to `CassandraSink` for its lifetime. Scoped: closes on
    * job shutdown or on failure of the scope.
    *
    * **Requires the keyspace to exist** — the `CassandraSchema` layer
    * (the DDL) must run **before** this session is opened. Compose the
    * layers so the schema completes first:
    *
    * {{{
    * val sessionLayer = CassandraSchema.layer >>> CassandraSession.runtime
    * }}}
    */
  val runtime: ZLayer[AppConfig, Throwable, CqlSession] =
    ZLayer.scoped {
      for
        cfg <- ZIO.service[AppConfig]
        session <- ZIO.acquireRelease(
          ZIO.attempt(openSession(cfg.cassandra, withKeyspace = true))
        )(s => ZIO.attempt(s.close()).orDie)
      yield session
    }

  /** Opens a CqlSession. Does NOT register a finalizer — the caller is
    * responsible for closing. The `bootstrap`/`runtime` layers above
    * handle that; this is exposed for tests and one-off diagnostics.
    *
    * `withKeyspace = false` for bootstrap (DDL needs to CREATE KEYSPACE,
    * which can't reference an existing keyspace). `true` for runtime.
    *
    * The driver tuning from `cfg.driver` is applied via the driver
    * config loader:
    *   - `requestTimeoutSeconds` → `basic.request.timeout`
    *   - `maxRequestsPerConnection` → `advanced.connection.max-requests-per-connection`
    * The `consistency` is applied per statement by the sink
    * (`BoundStatement.setConsistencyLevel`) — not at the session level.
    */
  private[cassandra] def openSession(
    cfg: CassandraConfig,
    withKeyspace: Boolean
  ): CqlSession =
    val loader: DriverConfigLoader =
      DriverConfigLoader
        .programmaticBuilder()
        .withDuration(
          DefaultDriverOption.REQUEST_TIMEOUT,
          Duration.ofSeconds(cfg.driver.requestTimeoutSeconds.toLong)
        )
        .withInt(
          DefaultDriverOption.CONNECTION_MAX_REQUESTS,
          cfg.driver.maxRequestsPerConnection
        )
        .build()

    val builder = CqlSession
      .builder()
      .withConfigLoader(loader)

    cfg.contactPointList.foreach { host =>
      builder.addContactPoint(new InetSocketAddress(host, cfg.port))
    }

    builder.withLocalDatacenter(cfg.localDatacenter)

    if withKeyspace then builder.withKeyspace(cfg.keyspace)

    if cfg.hasAuth then
      builder.withAuthCredentials(cfg.username, cfg.password)

    builder.build()
