package forex.domain

import cats.Show

sealed trait Currency

object Currency {
  case object AUD extends Currency
  case object CAD extends Currency
  case object CHF extends Currency
  case object EUR extends Currency
  case object GBP extends Currency
  case object NZD extends Currency
  case object JPY extends Currency
  case object SGD extends Currency
  case object USD extends Currency

  implicit val show: Show[Currency] = Show.show {
    case AUD => "AUD"
    case CAD => "CAD"
    case CHF => "CHF"
    case EUR => "EUR"
    case GBP => "GBP"
    case NZD => "NZD"
    case JPY => "JPY"
    case SGD => "SGD"
    case USD => "USD"
  }

  val supported: List[Currency] = List(AUD, CAD, CHF, EUR, GBP, NZD, JPY, SGD, USD)

  private val byName: Map[String, Currency] = supported.map(c => show.show(c) -> c).toMap

  def fromStringOpt(s: String): Option[Currency] = byName.get(s.toUpperCase)

  def fromString(s: String): Currency =
    fromStringOpt(s).getOrElse(throw new IllegalArgumentException(s"Unsupported currency: $s"))

}
