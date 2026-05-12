package forex.services.rates

import cats.Applicative
import cats.effect.{ Clock, Concurrent, Timer }
import forex.config.OneFrameConfig
import forex.services.oneframe.OneFrameClient
import interpreters._

object Interpreters {
  def dummy[F[_]: Applicative]: Algebra[F] = new OneFrameDummy[F]()

  def live[F[_]: Concurrent: Timer: Clock](client: OneFrameClient[F], config: OneFrameConfig): F[Algebra[F]] =
    OneFrameCached.create[F](client, config)
}
