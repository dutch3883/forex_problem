package forex.infra.oneframe.interpreters

import cats.effect.Concurrent
import cats.syntax.applicativeError._
import cats.syntax.either._
import cats.syntax.functor._
import cats.syntax.show._
import forex.config.OneFrameConfig
import forex.domain.{ Currency, Price, Rate, Timestamp }
import forex.services.oneframe.Algebra
import forex.services.oneframe.errors.Error
import io.circe.{ Decoder, HCursor }
import io.circe.parser.decode
import org.http4s.circe._
import org.http4s.client.Client
import org.http4s.{ Header, Request, Uri }
import org.typelevel.ci.CIString

import java.time.{ LocalDateTime, ZoneOffset, OffsetDateTime }

class Http4sOneFrameClient[F[_]: Concurrent](
    client: Client[F],
    config: OneFrameConfig
) extends Algebra[F] {

  import Http4sOneFrameClient._

  implicit val oneFrameResponseEntityDecoder: org.http4s.EntityDecoder[F, OneFrameResponse] = jsonOf[F, OneFrameResponse]
  implicit val oneFrameResponseListEntityDecoder: org.http4s.EntityDecoder[F, List[OneFrameResponse]] = jsonOf[F, List[OneFrameResponse]]

  override def fetchAll(pairs: List[Rate.Pair]): F[Error Either List[Rate]] = {
    val pairValues = pairs.map(p => s"${p.from.show}${p.to.show}")
    Uri.fromString(config.uri) match {
      case Left(e) =>
        Concurrent[F].pure(Error.OneFrameLookupFailed(s"Invalid OneFrame URI: ${e.sanitized}").asLeft)
      case Right(baseUri) =>
        fetchWithUri(baseUri.withMultiValueQueryParams(Map("pair" -> pairValues)))
    }
  }

  private def fetchWithUri(uri: Uri): F[Error Either List[Rate]] = {
    val request = Request[F](
      method = org.http4s.Method.GET,
      uri = uri,
      headers = org.http4s.Headers(Header.Raw(CIString(config.tokenHeaderName), config.token))
    )

    client.run(request).use { response =>
      (response.status match {
        case org.http4s.Status.Ok =>
          response.bodyText.compile.string.map { body =>
            decode[List[OneFrameResponse]](body) match {
              case Right(responses) =>
                responses
                  .map(r => Rate(Rate.Pair(r.from, r.to), Price(r.price), Timestamp(r.timestamp)))
                  .asRight[Error]
              case Left(_) =>
                decode[OneFrameErrorResponse](body) match {
                  case Right(OneFrameErrorResponse("Forbidden")) =>
                    Error.OneFrameUnauthorized("Invalid or missing token").asLeft
                  case Right(OneFrameErrorResponse(msg)) =>
                    Error.OneFrameParseFailed(s"OneFrame error: $msg").asLeft
                  case Left(e) =>
                    Error.OneFrameParseFailed(s"Failed to parse response: ${e.getMessage}").asLeft
                }
            }
          }

        case status =>
          response.bodyText.compile.string.map { body =>
            Error.OneFrameLookupFailed(s"HTTP ${status.code}: $body").asLeft
          }
      }): F[Error Either List[Rate]]
    }.handleError { e =>
      Error.OneFrameLookupFailed(s"Connection failed: ${e.getMessage}").asLeft
    }
  }
}


object Http4sOneFrameClient {

  final case class OneFrameErrorResponse(error: String)

  implicit val oneFrameErrorResponseDecoder: Decoder[OneFrameErrorResponse] =
    Decoder.forProduct1("error")(OneFrameErrorResponse.apply)

  final case class OneFrameResponse(
      from: Currency,
      to: Currency,
      bid: BigDecimal,
      ask: BigDecimal,
      price: BigDecimal,
      timestamp: OffsetDateTime
  )

  implicit val currencyDecoder: Decoder[Currency] =
    Decoder.decodeString.emap(s => Currency.fromStringOpt(s).toRight(s"Unsupported currency: $s"))

  // OneFrame spec shows no-offset format "2019-01-01T00:00:00.000" but live service returns "Z".
  // Try OffsetDateTime first, fall back to LocalDateTime treated as UTC.
  implicit val oneFrameTimestampDecoder: Decoder[OffsetDateTime] =
    Decoder.decodeString.emap { s =>
      scala.util.Try(OffsetDateTime.parse(s))
        .orElse(scala.util.Try(LocalDateTime.parse(s).atOffset(ZoneOffset.UTC)))
        .toEither.left.map(e => s"Invalid timestamp '$s': ${e.getMessage}")
    }

  implicit val oneFrameResponseDecoder: Decoder[OneFrameResponse] = (c: HCursor) =>
    for {
      from      <- c.downField("from").as[Currency]
      to        <- c.downField("to").as[Currency]
      bid       <- c.downField("bid").as[BigDecimal]
      ask       <- c.downField("ask").as[BigDecimal]
      price     <- c.downField("price").as[BigDecimal]
      timestamp <- c.downField("time_stamp").as[OffsetDateTime]
    } yield OneFrameResponse(from, to, bid, ask, price, timestamp)

}
