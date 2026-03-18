import org.apache.spark.SparkContext
import org.apache.spark.SparkConf

object Covariance {

  private def parseRow(line: String): Array[Double] =
    line.trim.split("\\s+").filter(_.nonEmpty).map(_.toDouble)

  // Parse "item user rating"
  private def parseTriple(line: String): (Int, Int, Double) = {
    val parts = line.trim.replaceAll(",", " ").split("\\s+").filter(_.nonEmpty)
    require(parts.length >= 3, s"Bad triple line: $line")
    (parts(0).toInt,   // item index
     parts(1).toInt,   // user index
     parts(2).toDouble // rating value
    )
  }

  def main(args: Array[String]): Unit = {

    require(args.length >= 3,
      "Usage: Covariance <numUsers> <rating_matrix.txt> <outputDir>")

    val numUsers     = args(0).toInt
    val ratingsFile  = args(1)
    val outputDir    = args(2)

    val conf = new SparkConf().setAppName("Covariance")
    val sc   = new SparkContext(conf)

    val rawRatings = sc.textFile(ratingsFile).filter(_.trim.nonEmpty)

    val firstLine  = rawRatings.first()
    val isTripleFormat =
      firstLine.contains(",") || firstLine.trim.split("\\s+").length == 3

    // Compute user means
    val userMeansBroadcast = if (isTripleFormat) {

      val ratingTriples = rawRatings.map(parseTriple)

      val userSumCount = ratingTriples
        .map { case (_, user, rating) => (user, (rating, 1L)) }
        .reduceByKey { case ((sum1, c1), (sum2, c2)) => (sum1 + sum2, c1 + c2) }

      val userMeans = userSumCount.mapValues { case (sum, cnt) => sum / cnt }.collectAsMap()
      sc.broadcast(userMeans)

    } else {

      val rowMatrix = rawRatings.map(parseRow).cache()

      val userSumCount = rowMatrix.flatMap { row =>
        row.zipWithIndex.map { case (rating, user) => (user, (rating, 1L)) }
      }.reduceByKey { case ((sum1, c1), (sum2, c2)) => (sum1 + sum2, c1 + c2) }

      val userMeans = userSumCount.mapValues { case (sum, cnt) => sum / cnt }.collectAsMap()
      sc.broadcast(userMeans)
    }

    // Center ratings by subtracting user means
    val centeredRatingsByUser = if (isTripleFormat) {

      val ratingTriples = rawRatings.map(parseTriple)
      ratingTriples.map { case (item, user, rating) =>
        val mean = userMeansBroadcast.value.getOrElse(user, 0.0)
        (user, (item, rating - mean))
      }

    } else {

      // Center ratings by subtracting user means
      val rowMatrixWithIndex = rawRatings.map(parseRow).zipWithIndex
      rowMatrixWithIndex.flatMap { case (row, item) =>
        row.zipWithIndex.map { case (rating, user) =>
          val centered = rating - userMeansBroadcast.value(user)
          (user, (item.toInt, centered))
        }
      }
    }

    // Compute Covariance
    val dotProducts = centeredRatingsByUser
      .join(centeredRatingsByUser) // join on user
      .map { case (_, ((itemI, centeredI), (itemJ, centeredJ))) =>
        ((itemI, itemJ), centeredI * centeredJ)
      }
      .reduceByKey(_ + _)

    val covarianceMatrix = dotProducts.map {
      case ((itemI, itemJ), totalDot) =>
        val cov = totalDot / (numUsers - 1)
        s"$itemI $itemJ $cov"
    }

    covarianceMatrix.saveAsTextFile(outputDir)
    sc.stop()
  }
}
