import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.rdd.RDD

object CovarianceBonus {

  private def parseRow(line: String): Array[Double] =
    line.trim.split("\\s+").filter(_.nonEmpty).map(_.toDouble)

  // Parse "item user rating"
  private def parseTriple(line: String): (Long, Long, Double) = {
    val tok = line.trim.replaceAll(",", " ").split("\\s+").filter(_.nonEmpty)
    require(tok.length >= 3, s"Bad triple line: $line")
    (tok(0).toLong, tok(1).toLong, tok(2).toDouble) 
  }

  // Add two block matrices represented as 1D arrays
  private def addBlocks(a: Array[Double], b: Array[Double]): Array[Double] = {
    val res = a.clone()
    var i = 0
    while (i < res.length) {
      res(i) += b(i)
      i += 1
    }
    res
  }

  // Multiply A^T * B, where A and B are blockSize x blockSize matrices
  private def mulAtB(a: Array[Double], b: Array[Double], blockSize: Int): Array[Double] = {
    val n = blockSize
    val c = Array.fill(n * n)(0.0)

    var i = 0
    while (i < n) {         
      var j = 0
      while (j < n) {        
        var sum = 0.0
        var k = 0
        while (k < n) {      
          
          val a_ki = a(k + i * n)    // A(k, i)
          val b_kj = b(k + j * n)    // B(k, j)
          sum += a_ki * b_kj
          k += 1
        }
        c(i + j * n) = sum       
        j += 1
      }
      i += 1
    }
    c
  }

  def main(args: Array[String]): Unit = {
    require(
      args.length >= 3,
      "Usage: CovarianceBonus <numUsers> <rating_matrix.txt> <outputDir> [blockSize]"
    )

    val numUsers   = args(0).toInt     // n in X^T X / (n-1)
    val ratingsFile = args(1)
    val outputDir   = args(2)
    val blockSize   = if (args.length >= 4) args(3).toInt else 2  

    val conf = new SparkConf().setAppName("CovarianceBonus")
    val sc   = new SparkContext(conf)

    val rawRatings = sc.textFile(ratingsFile).filter(_.trim.nonEmpty)

    val firstLine      = rawRatings.first()
    val isTripleFormat =
      firstLine.contains(",") || firstLine.trim.split("\\s+").length == 3

    val triples: RDD[(Long, Long, Double)] =
      if (isTripleFormat) {
        rawRatings.map(parseTriple)    
      } else {
        rawRatings.map(parseRow).zipWithIndex.flatMap { case (row, itemIdx) =>
          row.zipWithIndex.map { case (rating, userIdx) =>
            (itemIdx.toLong, userIdx.toLong, rating)
          }
        }
      }

    val userSumCount = triples
      .map { case (_, user, rating) => (user, (rating, 1L)) }
      .reduceByKey { case ((s1, c1), (s2, c2)) => (s1 + s2, c1 + c2) }

    val userMeans = userSumCount
      .mapValues { case (sum, cnt) => sum / cnt }
      .collectAsMap()

    val userMeansBC = sc.broadcast(userMeans)

    // centeredRatingsByUser: (user, (item, centeredRating))
    val centeredRatingsByUser: RDD[(Long, (Long, Double))] =
      triples.map { case (item, user, rating) =>
        val mean = userMeansBC.value.getOrElse(user, 0.0)
        (user, (item, rating - mean))
      }

    // Convert to (rowIndex, colIndex, value) = (user, item, centeredRating)
    val centeredCoords: RDD[(Long, Long, Double)] =
      centeredRatingsByUser.map { case (user, (item, centered)) =>
        (user, item, centered) 
      }

    // Create block matrices
    val xBlocks: RDD[((Int, Int), Array[Double])] = centeredCoords
      .map { case (rowIndex, colIndex, value) =>
        val blockRow = (rowIndex / blockSize).toInt      
        val blockCol = (colIndex / blockSize).toInt   

        val inBlockRow = (rowIndex % blockSize).toInt
        val inBlockCol = (colIndex % blockSize).toInt

        val idx = inBlockRow + inBlockCol * blockSize

        val blockArray = Array.fill(blockSize * blockSize)(0.0)
        blockArray(idx) = value

        ((blockRow, blockCol), blockArray)
      }
      .reduceByKey(addBlocks)  

    val blocksByRow: RDD[(Int, Iterable[(Int, Array[Double])])] =
      xBlocks.map { case ((blockRow, blockCol), mat) =>
        (blockRow, (blockCol, mat))
      }.groupByKey()

    // For each row-block r, compute all (p,q) partial products (X[r,p])^T * X[r,q]
    val partialCovBlocks: RDD[((Int, Int), Array[Double])] =
      blocksByRow.flatMap { case (_, blocksIter) =>
        val blocks = blocksIter.toArray  
        val buf = scala.collection.mutable.ArrayBuffer[((Int, Int), Array[Double])]()
        var i = 0
        while (i < blocks.length) {
          val (colP, matP) = blocks(i)
          var j = 0
          while (j < blocks.length) {
            val (colQ, matQ) = blocks(j)
            val prod = mulAtB(matP, matQ, blockSize) 
            buf += (((colP, colQ), prod))
            j += 1
          }
          i += 1
        }
        buf
      }

    // Sum over all row-blocks r
    val covBlocksUnscaled: RDD[((Int, Int), Array[Double])] =
      partialCovBlocks.reduceByKey(addBlocks)

    val scale = 1.0 / (numUsers - 1).toDouble
    val covBlocks: RDD[((Int, Int), Array[Double])] =
      covBlocksUnscaled.mapValues { block =>
        val res = block.clone()
        var i = 0
        while (i < res.length) {
          res(i) *= scale
          i += 1
        }
        res
      }

    val formattedBlocks = covBlocks.map {
      case ((blockRow, blockCol), blockArray) =>
        s"$blockRow $blockCol ${blockArray.mkString(" ")}"
    }

    formattedBlocks.saveAsTextFile(outputDir)
    sc.stop()
  }
}
