package forex.services.oneframe

import forex.domain.Rate
import errors._

trait Algebra[F[_]] {
  def fetchAll(pairs: List[Rate.Pair]): F[Error Either List[Rate]]
}
