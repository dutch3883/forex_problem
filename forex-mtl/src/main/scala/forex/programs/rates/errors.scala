package forex.programs.rates

import forex.services.rates.errors.{ Error => RatesServiceError }

object errors {

  sealed trait Error extends Exception {
    def msg: String
    override def getMessage: String = msg
  }
  object Error {
    final case class RateLookupFailed(msg: String) extends Error
    final case class InvalidRequest(msg: String) extends Error
  }

  def toProgramError(error: RatesServiceError): Error = error match {
    case RatesServiceError.OneFrameLookupFailed(msg) => Error.RateLookupFailed(msg)
    case RatesServiceError.StaleRate(msg)            => Error.RateLookupFailed(msg)
    case RatesServiceError.RateNotFound(pair)        => Error.InvalidRequest(s"No rate available for pair: $pair")
  }
}
