package org.apache.spark.edu.wpi.dsrg.tscor.util

import java.io.Serializable

import breeze.linalg.min
import org.apache.spark.edu.wpi.dsrg.tscor.config.LogConfig
import org.apache.spark.edu.wpi.dsrg.tscor.stor.QueryMetric

object Evaluate extends Serializable {
  val logCfg = new LogConfig()

  def knn(result: List[(Array[Long], Array[Long])],
          duration: Long,
          knnK: Int,
          qms: Array[QueryMetric]
         ): Unit = {
    val effectResult = result.filter { case (query_result, ground_truth) => ground_truth.length == query_result.length }

    val recall = Util.meanDouble(effectResult.map { case (query_result, ground_truth) => callRecall(query_result, ground_truth) })
    val errors = effectResult.map { case (query_result, ground_truth) => calErrorRatio(query_result, ground_truth) }
    Util.writeLog(errors.mkString(" * "), "./etc/log/debug.log", false)
    val errorRatio = Util.meanDouble(errors)

    val content =
      ("\n==> Result Report: %d-NN Query" +
        //        "\n * isLevel           \t%b" +
        "\n * query number    \t%d" +
        "\n * uneffectQuery   \t%d" +
        "\n * # block         \t%.2f" +
        "\n * # candidate     \t%.2f" +
        "\n * # selectivity   \t%.3f" +
        "\n * # global_level  \t%.2f" +
        "\n * # local_level   \t%.2f" +
        "\n * error ratio     \t%.3f" +
        "\n * recall          \t%.3f" +
        "\n * avg time        \t%d ms, %d s"
        ).format(
        knnK,
        //        isLevel,
        result.size,
        result.length - effectResult.length,
        qms.map(_.block).sum * 1.0 / result.size,
        qms.map(_.candidate).sum * 1.0 / result.size,
        qms.map(_.candidate).sum * 1.0 / (result.size * knnK),
        qms.map(_.global_level).sum * 1.0 / result.size,
        qms.map(_.local_level).sum * 1.0 / result.size,
        errorRatio,
        recall,
        (duration / result.size).toInt,
        (duration / (result.size * 1000)).toInt
      )

    printLog(content)
  }

  private[tscor] def calErrorRatio(values: Array[Long], gTruth: Array[Long]): Double = {
    val values_sort = values.sortWith(_ < _)
    val gTruth_sort = gTruth.sortWith(_ < _)

    val length = min(values_sort.length, gTruth_sort.length)
    val result = new Array[Double](length)

    for (i <- 0 until length) {
      if (gTruth_sort(i) == 0)
        result(i) = 1.0
      else {
        result(i) = values_sort(i) * 1.0 / gTruth_sort(i)
      }
    }
    Util.meanDouble(result.toList)
  }

  private[tscor] def callRecall(listC: Array[Long], listG: Array[Long]): Double = {
    val leftSort = listC.sortWith(_ < _)
    val rightSort = listG.sortWith(_ < _)

    val len = leftSort.length
    var sameValue = 0
    var leftIdx = 0
    var rightIdx = 0

    do {
      if (leftSort(leftIdx) == rightSort(rightIdx)) {
        sameValue += 1
        leftIdx += 1
        rightIdx += 1
      } else if (leftSort(leftIdx) > rightSort(rightIdx)) {
        rightIdx += 1
      } else {
        leftIdx += 1
      }
    } while (leftIdx < len && rightIdx < len)

    sameValue.toDouble / len
  }

  private[this] def printLog(content: String): Unit = {
    Util.writeLog(content, logCfg.logPath, isPrint = true)
  }
}
