package forex.services

package object oneframe {
  type OneFrameClient[F[_]] = Algebra[F]
}
