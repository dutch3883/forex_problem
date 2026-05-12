package forex

import scala.concurrent.ExecutionContext
import cats.effect._
import cats.syntax.flatMap._
import forex.config._
import forex.services.RatesServices
import forex.services.oneframe.{ Interpreters => OneFrameInterpreters }
import fs2.Stream
import org.http4s.blaze.client.BlazeClientBuilder
import org.http4s.blaze.server.BlazeServerBuilder

object Main extends IOApp {

  override def run(args: List[String]): IO[ExitCode] =
    new Application[IO].stream().compile.drain.as(ExitCode.Success)
}

class Application[F[_]: ConcurrentEffect: Timer] {

  def stream(): Stream[F, Unit] =
    for {
      config <- Config.stream("app")

      _ <- BlazeClientBuilder[F](ExecutionContext.global).stream.evalMap { httpClient =>
        val oneFrameClient = OneFrameInterpreters.http4s(httpClient, config.oneFrame)
        RatesServices.live[F](oneFrameClient, config.oneFrame).flatMap { ratesService =>
          BlazeServerBuilder[F](ExecutionContext.global)
            .bindHttp(config.http.port, config.http.host)
            .withHttpApp(new Module[F](config, ratesService).httpApp)
            .serve
            .compile
            .drain
        }
      }
    } yield ()

}
