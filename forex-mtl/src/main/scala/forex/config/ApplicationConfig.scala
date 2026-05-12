package forex.config

import scala.concurrent.duration.FiniteDuration

case class ApplicationConfig(
    http: HttpConfig,
    oneFrame: OneFrameConfig
)

case class HttpConfig(
    host: String,
    port: Int,
    timeout: FiniteDuration
)

case class OneFrameConfig(
    uri: String,
    token: String,
    tokenHeaderName: String,
    refreshInterval: FiniteDuration,
    cacheTimeout: FiniteDuration,
    pollInterval: FiniteDuration,
    pollTimeout: FiniteDuration,
    startupTimeout: FiniteDuration
)
