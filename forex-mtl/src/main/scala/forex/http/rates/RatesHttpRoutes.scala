package forex.http
package rates

import cats.data.Validated.{ Invalid, Valid }
import cats.data.ValidatedNel
import cats.effect.Sync
import cats.syntax.flatMap._
import forex.domain.Currency
import forex.programs.RatesProgram
import forex.programs.rates.errors.{ Error => ProgramError }
import forex.programs.rates.{ Protocol => RatesProgramProtocol }
import io.circe.Json
import io.circe.syntax._
import org.http4s.{ HttpRoutes, ParseFailure }
import org.http4s.circe._
import org.http4s.dsl.Http4sDsl
import org.http4s.server.Router

class RatesHttpRoutes[F[_]: Sync](rates: RatesProgram[F]) extends Http4sDsl[F] {

  import Converters._, QueryParams._, Protocol._

  private[http] val prefixPath = "/rates"

  private def errorJson(msgs: String*): Json = Json.obj("errors" -> msgs.toList.asJson)

  private type OptionalValidated = Option[ValidatedNel[ParseFailure, Currency]]

  private def validate(name: String, v: OptionalValidated): List[String] = v match {
    case None              => List(s"Missing required query parameter '$name'")
    case Some(Invalid(es)) => es.toList.map(_.sanitized)
    case Some(Valid(_))    => Nil
  }

  private val httpRoutes: HttpRoutes[F] = HttpRoutes.of[F] {
    case GET -> Root :? FromQueryParam(fromV) +& ToQueryParam(toV) =>
      val problems = validate("from", fromV) ++ validate("to", toV)

      if (problems.nonEmpty) BadRequest(errorJson(problems: _*))
      else (fromV, toV) match {
        case (Some(Valid(from)), Some(Valid(to))) if from == to =>
          BadRequest(errorJson("'from' and 'to' currencies must differ"))

        case (Some(Valid(from)), Some(Valid(to))) =>
          rates.get(RatesProgramProtocol.GetRatesRequest(from, to)).flatMap {
            case Right(rate)                            => Ok(rate.asGetApiResponse)
            case Left(e: ProgramError.InvalidRequest)   => BadRequest(errorJson(e.msg))
            case Left(e: ProgramError.RateLookupFailed) => InternalServerError(errorJson(e.msg))
          }

        case _ => BadRequest(errorJson(problems: _*))
      }
  }

  val routes: HttpRoutes[F] = Router(prefixPath -> httpRoutes)

}
