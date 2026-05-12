package forex.http.rates

import forex.domain.Currency
import org.http4s.{ ParseFailure, QueryParamDecoder }
import org.http4s.dsl.impl.OptionalValidatingQueryParamDecoderMatcher

object QueryParams {

  private val supportedList: String =
    Currency.supported.map(c => Currency.show.show(c)).mkString(", ")

  private[http] implicit val currencyQueryParam: QueryParamDecoder[Currency] =
    QueryParamDecoder[String].emap { s =>
      Currency
        .fromStringOpt(s)
        .toRight(ParseFailure(s"Unsupported currency: '$s'", s"Must be one of: $supportedList"))
    }

  object FromQueryParam extends OptionalValidatingQueryParamDecoderMatcher[Currency]("from")
  object ToQueryParam extends OptionalValidatingQueryParamDecoderMatcher[Currency]("to")

}
