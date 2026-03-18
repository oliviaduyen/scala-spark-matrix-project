import org.apache.spark.SparkContext
import org.apache.spark.SparkConf

object Multiply {

  private def parseTriple(line: String): (Int, Int, Double) = {
    val tokens = line.trim.replaceAll(",", " ").split("\\s+")
    require(tokens.length >= 3, s"Bad line: $line")
    (tokens(0).toInt, tokens(1).toInt, tokens(2).toDouble)
  }

  def main(args: Array[String]): Unit = {

    require(args.length >= 3, "Usage: Multiply <M-file> <N-file> <output-dir>")

    val conf = new SparkConf().setAppName("Multiply")
    val sc   = new SparkContext(conf)

    val Mfile = args(0)
    val Nfile = args(1)
    val outputDir = args(2)

    // Load matrices M and N in coordinate format
    val matrixM = sc.textFile(Mfile)
      .filter(_.trim.nonEmpty)
      .map(parseTriple)
      .map { case (i, j, v) => (j, (i, v)) }   // Key by j

    val matrixN = sc.textFile(Nfile)
      .filter(_.trim.nonEmpty)
      .map(parseTriple)
      .map { case (j, k, w) => (j, (k, w)) }   // Key by j

    // Compute C 
    val resultC = matrixM
      .join(matrixN)    // join on j
      .map { case (_, ((i, v), (k, w))) => ((i, k), v * w) }
      .reduceByKey(_ + _)
      .map { case ((i, k), value) => s"$i $k $value" }

    resultC.saveAsTextFile(outputDir)
    sc.stop()
  }
}
