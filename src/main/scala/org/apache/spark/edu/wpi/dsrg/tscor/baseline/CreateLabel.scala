package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import java.io.Serializable

import org.apache.spark.edu.wpi.dsrg.tscor.config.ClConfig
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

import scala.collection.mutable.ArrayBuffer
import scala.util.Random
import scala.util.Sorting.quickSort

object CreateLabel extends Serializable with Logging {
  def apply(spark: SparkSession): Unit = {
    val cfg = ClConfig.getClass(true)
    val cl = new CreateLabel(spark, cfg)

    if (cfg.dimCfg.height != 1) {
      cl.createKnnLabel_matric()
    } else {
      cl.createKnnLabel_vector()
    }
  }
}

class CreateLabel(spark: SparkSession, cfg: ClConfig) extends Serializable with Logging {

  def createKnnLabel_vector(): Unit = {
    val items = getSample_vector()

    val allPaths = Util.getPartitionList(cfg.isTraffic, cfg.trafficSize, cfg.dataPath).mkString(",")

    val savePath = cfg.getSavePath("knn")
    Util.checkAndRemovePath(savePath, cfg.logPath)

    val lableRDD = spark.sparkContext
      .objectFile[(Long, Array[Short])](allPaths)
      .flatMap { case (id, elem) => {
        val dists = Util.computeEuDistBatch(elem, items);
        dists.zipWithIndex.map { case (dist, idx) => (idx, dist) }
      }
      }.groupByKey()
      .mapValues(iter => {
        val tempArray = ArrayBuffer.empty[Long]
        val dists = iter.toSeq
        var quickArray = Array.empty[Long]

        for (elem <- dists) {
          if (quickArray.isEmpty) {
            if (tempArray.size != cfg.knnK) {
              tempArray += elem
            } else {
              quickArray = tempArray.toArray
              quickSort(quickArray)
            }
          } else {
            if (elem < quickArray.last) {
              quickArray(cfg.knnK - 1) = elem
              quickSort(quickArray)
            }
          }
        }
        quickArray
      })

    val dataRdd = spark.sparkContext.parallelize[Array[Short]](items)
      .zipWithIndex()
      .map { case (data, idx) => (idx.toInt, data) }

    dataRdd.join(lableRDD)
      .map(_._2)
      .saveAsObjectFile(savePath)
    printLog("--> finish knn label, save to %s".format(savePath))
  }

  def getSample_vector(): Array[Array[Short]] = {
    val allPaths = Util.getPartitionList(cfg.isTraffic, cfg.trafficSize, cfg.dataPath)

    printLog("DSP:%d vs K-Num:%d".format(allPaths.length, cfg.knnNum))

    if (allPaths.length > cfg.knnNum) {
      val paths = Random.shuffle(allPaths).take(cfg.knnNum)

      val rcdLB = ArrayBuffer.empty[Array[Short]]

      for (path <- paths) {
        val records = spark.sparkContext
          .objectFile[(Long, Array[Short])](path)
          .map { case (id, item) => item }
          .sample(false, 0.01)
          .collect()
        rcdLB += records(0)
      }
      rcdLB.toArray
    } else {
      val rcdLB = ArrayBuffer.empty[Array[Short]]

      for (path <- allPaths) {
        val records = spark.sparkContext
          .objectFile[(Long, Array[Short])](path)
          .map { case (id, item) => item }
          .sample(false, 0.1)
          .collect()

        val num = math.ceil(cfg.knnNum * 1.0 / allPaths.length).toInt

        rcdLB ++= records.take(num)
      }
      Random.shuffle(rcdLB.toList).toArray.take(cfg.knnNum)
    }
  }


  def createKnnLabel_matric(): Unit = {
    val items = getSample_matric()

    val allPaths = Util.getPartitionList(cfg.isTraffic, cfg.trafficSize, cfg.dataPath).mkString(",")

    val savePath = cfg.getSavePath("knn")
    Util.checkAndRemovePath(savePath, cfg.logPath)

    val lableRDD = spark.sparkContext
      .objectFile[(Long, Array[Array[Short]])](allPaths)
      .flatMap { case (id, elem) => {
        val dists = Util.computeEuDistBatch(elem.flatten, items);
        dists.zipWithIndex.map { case (dist, idx) => (idx, dist) }
      }
      }.groupByKey()
      .mapValues(iter => {
        val tempArray = ArrayBuffer.empty[Long]
        val dists = iter.toSeq
        var quickArray = Array.empty[Long]

        for (elem <- dists) {
          if (quickArray.isEmpty) {
            if (tempArray.size != cfg.knnK) {
              tempArray += elem
            } else {
              quickArray = tempArray.toArray
              quickSort(quickArray)
            }
          } else {
            if (elem < quickArray.last) {
              quickArray(cfg.knnK - 1) = elem
              quickSort(quickArray)
            }
          }
        }
        quickArray
      })

    val dataRdd = spark.sparkContext.parallelize[Array[Short]](items)
      .zipWithIndex()
      .map { case (data, idx) => (idx.toInt, data) }

    dataRdd.join(lableRDD)
      .map(_._2)
      .saveAsObjectFile(savePath)
    printLog("--> finish knn label, save to %s".format(savePath))
  }

  def getSample_matric(): Array[Array[Short]] = {
    val allPaths = Util.getPartitionList(cfg.isTraffic, cfg.trafficSize, cfg.dataPath)

    printLog("DSP:%d vs K-Num:%d".format(allPaths.length, cfg.knnNum))

    if (allPaths.length > cfg.knnNum) {
      val paths = Random.shuffle(allPaths).take(cfg.knnNum)

      val rcdLB = ArrayBuffer.empty[Array[Short]]

      for (path <- paths) {
        val records = spark.sparkContext
          .objectFile[(Long, Array[Array[Short]])](path)
          .map { case (id, item) => item.flatten }
          .sample(false, 0.01)
          .collect()
        rcdLB += records(0)
      }
      rcdLB.toArray
    } else {
      val rcdLB = ArrayBuffer.empty[Array[Short]]

      for (path <- allPaths) {
        val records = spark.sparkContext
          .objectFile[(Long, Array[Array[Short]])](path)
          .map { case (id, item) => item.flatten }
          .sample(false, 0.1)
          .collect()

        val num = math.ceil(cfg.knnNum * 1.0 / allPaths.length).toInt

        rcdLB ++= records.take(num)
      }
      Random.shuffle(rcdLB.toList).toArray.take(cfg.knnNum)
    }
  }

  private def printLog(content: String, isPrint: Boolean = true): Unit = {
    Util.writeLog(content, cfg.logPath, isPrint)
  }
}