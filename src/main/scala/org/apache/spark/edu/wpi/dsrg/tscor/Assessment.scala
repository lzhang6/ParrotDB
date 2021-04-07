package org.apache.spark.edu.wpi.dsrg.tscor

import java.io.Serializable

import org.apache.spark.edu.wpi.dsrg.tscor.config.{AssConfig, LogConfig}
import org.apache.spark.edu.wpi.dsrg.tscor.corr.{CorEvaMetric, _}
import org.apache.spark.edu.wpi.dsrg.tscor.util.{DataLoader, GroupOps, Util}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.StorageLevel

import scala.collection.mutable.ArrayBuffer

object Assessment extends Serializable {
  val logCfg = new LogConfig()

  def apply(spark: SparkSession): Unit = {
    val cfg = AssConfig.getClass(true)
    val sampRepsRdd = preprocess(spark, cfg)
    val gsMetrics = gridSearch(sampRepsRdd, cfg)
    selectParameters(gsMetrics)
  }

  def preprocess(spark: SparkSession, cfg: AssConfig): RDD[(String, Array[Representation])] = {
    val dl = DataLoader(spark)
    //    val filePaths = dl.getSampFilePath(cfg.percent, cfg.dataPath, cfg.logPath)
    val filePaths = dl.getSampFilePath(cfg)
    val sampRepsRdd = dl.readAssessData(filePaths, cfg)

    sampRepsRdd
  }

  def gridSearch(repsRdd: RDD[(String, Array[Representation])], cfg: AssConfig):
  Array[(Int, Float, CorEvaMetric)] = {
    val gsMetrics = ArrayBuffer.empty[(Int, Float, CorEvaMetric)]
    repsRdd.persist(StorageLevel.MEMORY_AND_DISK)

    printLog("--> Finish sequence Read Sample Dataset")
    printLog("--> Start Grid Search")

    for (radius <- cfg.radiusMax to cfg.radiusMin by -1) {
      val startTime = System.currentTimeMillis()

      val ballRdd = repsRdd
        .mapValues(x => GroupOps.ballPartitionWithoutRid(x, radius))
        .persist(StorageLevel.MEMORY_AND_DISK)

      var epsilon = cfg.epsilonMin
      var vrp = 0.0
      var NaNStop = true

      do {
        val splitRdd = ballRdd
          .mapValues(x => GroupOps.splitPatVioWithoutRid(x._1, x._2, x._3, epsilon))
          .persist(StorageLevel.MEMORY_ONLY)

        val patAry = splitRdd
          .flatMap(_._2._2)
          .reduceByKey((x, y) => x + y).map(_._2)
          .collect()

        val subtotalPatColVio = splitRdd
          .map(x => (x._2._1, x._2._2.map(_._2), x._2._3))
          .collect()

        splitRdd.unpersist()

        val endTime = System.currentTimeMillis()
        val metric = GroupOps.calMetrics(subtotalPatColVio, patAry, (endTime - startTime) / 1000L)

        if (metric.vrp > cfg.vrpMax || metric.afi._1.isNaN) {
          if (metric.vrp > cfg.vrpMax) {
            printLog("TERMINAL: radius %3d, epsilon %.3f, maxVrp %.3f /%.3f ".format(radius, epsilon, metric.vrp, cfg.vrpMax))
          } else {
            printLog("TERMINAL: radius %3d, epsilon %.3f, Afi-1 %.3f, Afi-2 %.3f ".format(radius, epsilon, metric.afi._1, metric.afi._2))
            NaNStop = false
            // NaN means empty folder exists;
          }
        } else {
          printLog("radius %d, epsilon %.3f, %s".format(radius, epsilon, metric.toString()))
          gsMetrics += ((radius, epsilon, metric))
        }

        epsilon += cfg.epsilonStep
        vrp = metric.vrp
      } while (vrp <= cfg.vrpMax && NaNStop)

      ballRdd.unpersist()
    }

    repsRdd.unpersist()
    printLog("--> Finish Grid Search")
    gsMetrics.toArray
  }

  def detectOutlierPartition(radius: Int, eplison: Float, spark: SparkSession): Unit = {
    val cfg = AssConfig.getClass(true)
    val filePaths = Util.getFileNextLevelDir(cfg.dataPath)

    val dl = DataLoader(spark)
    val rdd = dl.readAssessData(filePaths, cfg)
    val result = rdd.mapValues(x => {
      val output1 = GroupOps.ballPartitionWithoutRid(x, radius)
      val output2 = GroupOps.splitPatVioWithoutRid2(output1._1, output1._2, output1._3, eplison)
      output2
    }).collect()

    val output = result.map { case (meta, info) =>
      ("meta: %12s, " +
        "total: %5d, " +
        "outlier: %4d, " +
        "pattern: %2d, %s; "
//        +"\t outlier: %s"
        )
        .format(meta,
          info._1,
          info._3.map(_.freq).sum,
          info._2.length,info._2.map(_._2).mkString("-")
//          ,info._3.map(_.freq).mkString("-")
        )
    }.mkString("\n")

    printLog("\n"+output)

    val output2= result.map{case (meta, info) => (meta, info._2.map(_._1))}

    val output3 =  output2.map(x =>  "\n"+x._1 +"\n"+ x._2.mkString("\n"))
    printLog(output3.mkString("\n"))


    val patterns = output2.flatMap(_._2).map(_.split("-").map(x => x.toByte))

    val dist = patterns.map(x =>  patterns.map(p => Util.calL1Norm(p,x)).mkString(" - "))
    for (elem <- dist) {
      println(elem)
    }

//    val output4 = output2.filter(x => x._2.size !=1 || x._2(0).split("-").map(_.toInt).sum!=0 )
//    printLog(output4.map(x =>  "\n"+x._1 +"\n"+ x._2.mkString("\n")).mkString("\n"))

//    printLog(output4.map(_._1 ).mkString("\n"))
  }

  def selectParameters(gsMetrics: Array[(Int, Float, CorEvaMetric)]): Unit = {
    //    gsMetrics.foreach(x => printLog("radius %d, epsilon %.3f, %s".format(x._1, x._2, x._3.toString())))
    gsMetrics.foreach(x => println("%d, %.3f, %.3f, %.3f, %.3f".format(x._1, x._2, x._3.afi._1, x._3.afi._2, x._3.vrp)))

    if (gsMetrics.size > 0) {
      val maxAfi_1 = gsMetrics.map(_._3.afi._1).max
      val largeAfi_1 = gsMetrics.filter(x => x._3.afi._1 == maxAfi_1)

      val result = if (largeAfi_1.size == 1) {
        largeAfi_1.head
      } else {
        val minR = largeAfi_1.map(_._1).min
        val minRadius = largeAfi_1.filter(x => x._1 == minR)
        if (minRadius.size == 1) {
          minRadius.head
        } else {
          val minEps = minRadius.map(_._2).min
          minRadius.filter(x => x._2 == minEps).head
        }
      }

      printLog("--> Hyper-Parameter: radius %d, epsilon %.3f, %s".format(result._1, result._2, result._3.toString()))
    } else {
      printLog("No result, check your configuration")
    }
  }

  private[tscor] def printLog(content: String): Unit = {
    Util.writeLog(content, logCfg.logPath, true)
  }
}