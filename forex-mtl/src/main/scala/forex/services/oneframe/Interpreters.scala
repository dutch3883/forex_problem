package forex.services.oneframe

import cats.effect.Concurrent
import forex.infra.oneframe.interpreters.Http4sOneFrameClient
import org.http4s.client.Client
import forex.config.OneFrameConfig

object Interpreters {
  def http4s[F[_]: Concurrent](client: Client[F], config: OneFrameConfig): Algebra[F] =
    new Http4sOneFrameClient[F](client, config)
}