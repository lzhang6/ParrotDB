package org.apache.spark.edu.wpi.dsrg.tscor.util

import java.io.Serializable

import org.apache.spark.edu.wpi.dsrg.tscor.config.{AssConfig, LogConfig, StoConfig}
import org.apache.spark.edu.wpi.dsrg.tscor.corr._
import org.apache.spark.edu.wpi.dsrg.tscor.stor.Local
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql._

import scala.collection.mutable.ListBuffer
import scala.util.Random

object DataLoader {
  def apply(spark: SparkSession): DataLoader = new DataLoader(spark)
}

class DataLoader(spark: SparkSession) extends Logging with Serializable {
  def getSampFilePath(cfg: AssConfig): List[String] = {
    val fileList = getPartitionList(cfg.isTraffic, cfg.trafficSize, cfg.dataPath)

    val sampleFilePathList = if (cfg.percent == 1.0F) {
      fileList
    } else {
      Random.shuffle(fileList).take((fileList.length * cfg.percent).toInt)
    }

    printLog("--> Data Series Partition Num: %d, and percent: %.2f".format(sampleFilePathList.size, cfg.percent))
    sampleFilePathList
  }

  def readAssessData(filePaths: List[String], cfg: AssConfig): RDD[(String, Array[Representation])] = {
    val repRdds = ListBuffer.empty[RDD[(String, Array[Representation])]];

    if (cfg.dimCfg.height != 1) {
      // metric process
      for (filePath <- filePaths) {
        val meta = filePath.split("/").last

        val repRdd = spark.sparkContext.objectFile[(Long, Array[Array[Short]])](filePath)
          .map { case (id, item) => Sketch.cvt(item, cfg.dimCfg, cfg.sketchCfg) }
          .coalesce(1)
          .mapPartitions(iter => {
            val respIter = Sketch.hashReduce(iter)
            Iterator((meta, respIter))
          });

        repRdds += repRdd;
      }

      val sampRdd = spark.sparkContext.union(repRdds.toList);
      sampRdd;
    } else {
      // vector process
      for (filePath <- filePaths) {
        val meta = filePath.split("/").last

        val repRdd = spark.sparkContext.objectFile[(Long, Array[Short])](filePath)
          .map { case (id, item) => Sketch.cvt_vector(item, cfg.dimCfg, cfg.sketchCfg) }
          .coalesce(1)
          .mapPartitions(iter => {
            val respIter = Sketch.hashReduce(iter)
            Iterator((meta, respIter))
          });

        repRdds += repRdd;
      }

      val sampRdd = spark.sparkContext.union(repRdds.toList);
      sampRdd;
    }
  }

  def readStorageData(cfg: StoConfig, radius: Int, epsilon: Float):
  RDD[(String, Long, Local, Array[HRepresentation], Array[LPattern])] = {

    val filePaths = getPartitionList(cfg.isTraffic, cfg.trafficSize, cfg.dataPath)
    val binRidRowRddLB = ListBuffer.empty[RDD[(String, Long, Local, Array[HRepresentation], Array[LPattern])]]

    if (cfg.dimCfg.height != 1) {
      // metric process
      for (filePath <- filePaths) {
        val meta = filePath.split("/").last

        val binHashRidRowRdd = spark.sparkContext.objectFile[(Long, Array[Array[Short]])](filePath)
          .map { case (id, item) => (id, Sketch.cvt(item, cfg.dimCfg, cfg.sketchCfg)) }
          .coalesce(1)
          .mapPartitions(iter => {
            val sketchAry = Sketch.hashReduceWithRid(iter)
            val (rcdNum, local, hvios, lpats) = GroupOps.executeWithRidBundle(sketchAry, radius, epsilon, cfg.sketchCfg.bitLen, cfg.dimCfg.sketchLen)
            Iterator((meta, rcdNum, local, hvios, lpats))
          })

        binRidRowRddLB += binHashRidRowRdd
      }
    } else {
      // vector process
      for (filePath <- filePaths) {
        val meta = filePath.split("/").last

        val binHashRidRowRdd = spark.sparkContext.objectFile[(Long, Array[Short])](filePath)
          .map { case (id, item) => (id, Sketch.cvt_vector(item, cfg.dimCfg, cfg.sketchCfg)) }
          .coalesce(1)
          .mapPartitions(iter => {
            val sketchAry = Sketch.hashReduceWithRid(iter)
            val (rcdNum, local, hvios, lpats) = GroupOps.executeWithRidBundle(sketchAry, radius, epsilon, cfg.sketchCfg.bitLen, cfg.dimCfg.sketchLen)
            Iterator((meta, rcdNum, local, hvios, lpats))
          })

        binRidRowRddLB += binHashRidRowRdd
      }
    }

    val binRibRowRdd = spark.sparkContext.union(binRidRowRddLB.toList)
    binRibRowRdd
  }

  def getPartitionList(isTraffic: Boolean, trafficSize: Float, dataPath: String): List[String] = {
    val fileList = if (isTraffic) {
      val wholeList = Util.getFileNextLevelDir(dataPath)
      wholeList.dropRight((wholeList.length * (1 - trafficSize)).toInt)
    } else {
      Util.getFileNextLevelDir(dataPath)
    }

    fileList
  }

  private[tscor] def printLog(content: String, isPrint: Boolean = true, error: Boolean = false): Unit = {
    val logcfg = new LogConfig
    if (error) {
      Util.writeLog(content, logcfg.logPath, isPrint = false)
      logError(content)
    } else {
      Util.writeLog(content, logcfg.logPath, isPrint)
    }
  }
}