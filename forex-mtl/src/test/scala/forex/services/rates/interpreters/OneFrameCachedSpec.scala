package forex.services.rates.interpreters

import cats.effect.{Clock, Concurrent, IO, Timer}
import cats.effect.concurrent.Ref
import cats.syntax.flatMap._
import forex.config.OneFrameConfig
import forex.domain.{Currency, Price, Rate, Timestamp}
import forex.services.oneframe.Algebra
import forex.services.oneframe.errors.{Error => OneFrameError}
import forex.services.rates.errors.Error
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.time.OffsetDateTime
import scala.concurrent.ExecutionContext
import scala.concurrent.duration._

class OneFrameCachedSpec extends AnyFunSuite with Matchers {

  implicit val cs: cats.effect.ContextShift[IO] = IO.contextShift(ExecutionContext.global)
  implicit val timer: Timer[IO]                 = IO.timer(ExecutionContext.global)
  implicit val clock: Clock[IO]                 = timer.clock

  private val pair     = Rate.Pair(Currency.USD, Currency.JPY)
  private val rate     = Rate(pair, Price(BigDecimal("110.5")), Timestamp(OffsetDateTime.now))
  private val allRates = List(rate)

  private def config(
    refreshInterval: FiniteDuration = 1.hour,
    cacheTimeout: FiniteDuration    = 5.minutes,
    pollInterval: FiniteDuration    = 10.millis,
    pollTimeout: FiniteDuration     = 500.millis,
    startupTimeout: FiniteDuration  = 30.seconds
  ): OneFrameConfig = OneFrameConfig(
    uri             = "http://localhost:8080",
    token           = "test-token",
    tokenHeaderName = "token",
    refreshInterval = refreshInterval,
    cacheTimeout    = cacheTimeout,
    pollInterval    = pollInterval,
    pollTimeout     = pollTimeout,
    startupTimeout  = startupTimeout
  )

  private def stubClient(response: IO[Either[OneFrameError, List[Rate]]]): Algebra[IO] =
    (_: List[Rate.Pair]) => response

  private def run[A](io: IO[A]): A = io.unsafeRunSync()

  import OneFrameCached.CacheState

  // ─── get ──────────────────────────────────────────────────────────────────

  test("get returns rate from a valid cache") {
    run(for {
      cache   <- Ref.of[IO, Option[CacheState]](None)
      service  = new OneFrameCached[IO](stubClient(IO.pure(Right(allRates))), cache, config())
      _       <- service.refreshCache
      result  <- service.get(pair)
    } yield result shouldBe Right(rate))
  }

  test("get returns RateNotFound when pair is absent from populated cache") {
    run(for {
      cache   <- Ref.of[IO, Option[CacheState]](None)
      service  = new OneFrameCached[IO](stubClient(IO.pure(Right(Nil))), cache, config())
      _       <- service.refreshCache
      result  <- service.get(pair)
    } yield result shouldBe Left(Error.RateNotFound(s"${pair.from}/${pair.to}")))
  }

  test("get returns StaleRate after poll timeout when cache is expired and no refresh runs") {
    val staleTs = OffsetDateTime.now.minusMinutes(10)
    run(for {
      cache   <- Ref.of[IO, Option[CacheState]](Some(CacheState(allRates, staleTs)))
      service  = new OneFrameCached[IO](stubClient(IO.pure(Right(allRates))), cache,
                   config(cacheTimeout = 1.minute, pollTimeout = 100.millis, pollInterval = 20.millis))
      result  <- service.get(pair)
    } yield result shouldBe Left(Error.StaleRate("Fail to connect to external service")))
  }

  test("get polls and returns rate when cache is expired but background refresh succeeds") {
    val staleTs = OffsetDateTime.now.minusMinutes(10)
    run(for {
      cache   <- Ref.of[IO, Option[CacheState]](Some(CacheState(allRates, staleTs)))
      service  = new OneFrameCached[IO](stubClient(IO.pure(Right(allRates))), cache, config(cacheTimeout = 1.minute))
      _       <- Concurrent[IO].start(timer.sleep(50.millis) >> service.refreshCache.void)
      result  <- service.get(pair)
    } yield result shouldBe Right(rate))
  }

  test("get polls and returns rate when cache is empty at startup") {
    run(for {
      cache   <- Ref.of[IO, Option[CacheState]](None)
      service  = new OneFrameCached[IO](stubClient(IO.pure(Right(allRates))), cache, config())
      _       <- Concurrent[IO].start(timer.sleep(50.millis) >> service.refreshCache.void)
      result  <- service.get(pair)
    } yield result shouldBe Right(rate))
  }

  test("get returns StaleRate when poll times out with no data available") {
    run(for {
      cache   <- Ref.of[IO, Option[CacheState]](None)
      service  = new OneFrameCached[IO](
                   stubClient(IO.pure(Left(OneFrameError.OneFrameLookupFailed("down")))),
                   cache,
                   config(pollTimeout = 100.millis, pollInterval = 20.millis)
                 )
      result  <- service.get(pair)
    } yield result shouldBe Left(Error.StaleRate("Fail to connect to external service")))
  }

  test("refreshCache retries on transient error and succeeds") {
    run(for {
      attempts <- Ref.of[IO, Int](0)
      cache    <- Ref.of[IO, Option[CacheState]](None)
      client    = stubClient(attempts.updateAndGet(_ + 1).flatMap { n =>
                    if (n < 3) IO.pure(Left(OneFrameError.OneFrameLookupFailed("flaky")))
                    else IO.pure(Right(allRates))
                  })
      service   = new OneFrameCached[IO](client, cache, config())
      result   <- service.refreshCache
      n        <- attempts.get
    } yield {
      result shouldBe Right(())
      n shouldBe 3
    })
  }

  test("refreshCache does not retry on unauthorized error") {
    run(for {
      attempts <- Ref.of[IO, Int](0)
      cache    <- Ref.of[IO, Option[CacheState]](None)
      client    = stubClient(attempts.updateAndGet(_ + 1).as(
                    Left(OneFrameError.OneFrameUnauthorized("bad token"))
                  ))
      service   = new OneFrameCached[IO](client, cache, config())
      result   <- service.refreshCache
      n        <- attempts.get
    } yield {
      result shouldBe Left(OneFrameError.OneFrameUnauthorized("bad token"))
      n shouldBe 1
    })
  }

  // ─── refreshCache ─────────────────────────────────────────────────────────

  test("refreshCache populates cache on success") {
    run(for {
      cache   <- Ref.of[IO, Option[CacheState]](None)
      service  = new OneFrameCached[IO](stubClient(IO.pure(Right(allRates))), cache, config())
      result  <- service.refreshCache
      cached  <- cache.get
    } yield {
      result shouldBe Right(())
      cached.map(_.rates) shouldBe Some(allRates)
    })
  }

  test("refreshCache returns Left and leaves cache unchanged on client failure") {
    val err = OneFrameError.OneFrameLookupFailed("timeout")
    run(for {
      cache   <- Ref.of[IO, Option[CacheState]](None)
      service  = new OneFrameCached[IO](stubClient(IO.pure(Left(err))), cache, config())
      result  <- service.refreshCache
      cached  <- cache.get
    } yield {
      result shouldBe Left(err)
      cached shouldBe None
    })
  }

  // ─── backgroundRefresh ────────────────────────────────────────────────────

  test("backgroundRefresh calls client repeatedly on the configured interval") {
    val callCount = run(for {
      counter <- Ref.of[IO, Int](0)
      client   = stubClient(counter.update(_ + 1).as(Right(allRates)))
      cache   <- Ref.of[IO, Option[CacheState]](None)
      service  = new OneFrameCached[IO](client, cache, config(refreshInterval = 50.millis))
      fiber   <- Concurrent[IO].start(service.backgroundRefresh)
      _       <- timer.sleep(180.millis)
      _       <- fiber.cancel
      n       <- counter.get
    } yield n)

    callCount should be >= 3
  }

  // ─── create ───────────────────────────────────────────────────────────────

  test("create completes within startupTimeout when initial fetch hangs") {
    val hangingClient = stubClient(Timer[IO].sleep(10.seconds) >> IO.pure(Right(allRates)))
    run(for {
      service <- OneFrameCached.create[IO](hangingClient, config(startupTimeout = 100.millis))
      cached  <- service.get(pair)
    } yield cached shouldBe Left(Error.StaleRate("Fail to connect to external service")))
  }

  test("create performs initial refresh and auto-starts background refresh") {
    run(for {
      counter <- Ref.of[IO, Int](0)
      client   = stubClient(counter.update(_ + 1).as(Right(allRates)))
      service <- OneFrameCached.create[IO](client, config(refreshInterval = 50.millis))
      _       <- timer.sleep(180.millis)
      n       <- counter.get
      result  <- service.get(pair)
    } yield {
      n should be >= 4        // 1 initial + ≥3 background
      result shouldBe Right(rate)
    })
  }
}
