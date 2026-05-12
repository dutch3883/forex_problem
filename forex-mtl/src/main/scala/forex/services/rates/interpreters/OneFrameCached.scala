package forex.services.rates.interpreters

import cats.effect.{Clock, Concurrent, Timer}
import cats.effect.concurrent.Ref
import cats.effect.syntax.concurrent._
import cats.syntax.applicativeError._
import cats.syntax.either._
import cats.syntax.flatMap._
import cats.syntax.functor._
import forex.config.OneFrameConfig
import forex.domain.{Currency, Rate}
import forex.services.oneframe.OneFrameClient
import forex.services.oneframe.errors.{Error => OneFrameError}
import forex.services.rates.Algebra
import forex.services.rates.errors.Error
import org.slf4j.LoggerFactory

import java.time.{Instant, OffsetDateTime, ZoneOffset}
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.{FiniteDuration, _}

class OneFrameCached[F[_]: Concurrent: Timer: Clock](
    client: OneFrameClient[F],
    cache: Ref[F, Option[OneFrameCached.CacheState]],
    config: OneFrameConfig
) extends Algebra[F] {

  import OneFrameCached.{CacheState, logger}

  private val allPairs: List[Rate.Pair] =
    Currency.supported.flatMap(from => Currency.supported.filter(_ != from).map(Rate.Pair(from, _)))

  private def now: F[OffsetDateTime] =
    Clock[F].realTime(TimeUnit.MILLISECONDS).map(millis => OffsetDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC))

  private def isValid(timestamp: OffsetDateTime, now: OffsetDateTime): Boolean = {
    val elapsed = java.time.Duration.between(timestamp, now)
    elapsed.toNanos < config.cacheTimeout.toNanos
  }

  private def findRate(state: CacheState, pair: Rate.Pair): Either[Error, Rate] =
    state.rates.find(_.pair == pair).toRight(Error.RateNotFound(s"${pair.from}/${pair.to}"))

  private def readCache: F[(Option[CacheState], OffsetDateTime)] =
    for {
      c <- cache.get
      t <- now
    } yield (c, t)

  private def fetchWithRetry(retriesLeft: Int, delay: FiniteDuration): F[Either[OneFrameError, List[Rate]]] =
    client.fetchAll(allPairs).flatMap {
      case Left(_: OneFrameError.OneFrameLookupFailed) if retriesLeft > 0 =>
        Concurrent[F].delay(logger.warn(s"[OneFrameCached] transient error, retrying in $delay ($retriesLeft left)")) >>
          Timer[F].sleep(delay) >>
          fetchWithRetry(retriesLeft - 1, delay * 2)
      case result =>
        Concurrent[F].pure(result)
    }

  private[interpreters] def backgroundRefresh: F[Unit] =
    (Timer[F].sleep(config.refreshInterval) >> refreshCache.void).foreverM

  private[interpreters] def refreshCache: F[Either[OneFrameError, Unit]] =
    fetchWithRetry(retriesLeft = 5, delay = 1.second).flatMap {
      case Left(e: OneFrameError.OneFrameUnauthorized) =>
        Concurrent[F].delay(logger.error(s"[OneFrameCached] unauthorized — check token: $e")).as(e.asLeft)
      case Left(e: OneFrameError.OneFrameParseFailed) =>
        Concurrent[F].delay(logger.error(s"[OneFrameCached] parse failed — API contract changed: $e")).as(e.asLeft)
      case Left(e) =>
        Concurrent[F].delay(logger.warn(s"[OneFrameCached] refresh failed after retries: $e")).as(e.asLeft)
      case Right(rates) =>
        now.flatMap(ts => cache.set(Some(CacheState(rates, ts)))).as(().asRight)
    }

  private def pollForValidCache(maxWait: FiniteDuration, pollInterval: FiniteDuration): F[Either[Error, CacheState]] = {
    def step(deadline: OffsetDateTime): F[Either[Error, CacheState]] =
      readCache.flatMap { case (current, t) =>
        current.filter(s => isValid(s.timestamp, t)) match {
          case Some(state) => Concurrent[F].pure(state.asRight)
          case None        =>
            if (!t.isBefore(deadline)) Concurrent[F].pure(Error.StaleRate("Fail to connect to external service").asLeft)
            else Timer[F].sleep(pollInterval) >> step(deadline)
        }
      }
    now.flatMap(t => step(t.plusNanos(maxWait.toNanos)))
  }

  override def get(pair: Rate.Pair): F[Either[Error, Rate]] =
    readCache.flatMap { case (current, t) =>
      current match {
        case Some(state) if isValid(state.timestamp, t) =>
          Concurrent[F].pure(findRate(state, pair))
        case None | Some(_) =>
          pollForValidCache(config.pollTimeout, config.pollInterval).map(_.flatMap(findRate(_, pair)))
      }
    }
}

object OneFrameCached {
  private[interpreters] val logger = LoggerFactory.getLogger(classOf[OneFrameCached[Any]])

  case class CacheState(rates: List[Rate], timestamp: OffsetDateTime)

  def create[F[_]: Concurrent: Timer: Clock](
      client: OneFrameClient[F],
      config: OneFrameConfig
  ): F[Algebra[F]] =
    for {
      cache   <- Ref.of[F, Option[CacheState]](None)
      service =  new OneFrameCached[F](client, cache, config)
      _       <- service.refreshCache
                   .timeout(config.startupTimeout)
                   .flatMap {
                     case Left(e: OneFrameError.OneFrameUnauthorized) =>
                       Concurrent[F].raiseError[Unit](new RuntimeException(s"One Frame token is invalid: $e"))
                     case Left(e) =>
                       Concurrent[F].delay(logger.warn(s"[OneFrameCached] initial refresh failed: $e"))
                     case Right(_) =>
                       Concurrent[F].unit
                   }
                   .recoverWith {
                     case _: java.util.concurrent.TimeoutException =>
                       Concurrent[F].delay(logger.warn(s"[OneFrameCached] initial refresh timed out after ${config.startupTimeout}"))
                   }
      _       <- Concurrent[F].start(service.backgroundRefresh)
    } yield service
}
