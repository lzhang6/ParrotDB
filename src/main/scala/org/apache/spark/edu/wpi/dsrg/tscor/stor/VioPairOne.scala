package org.apache.spark.edu.wpi.dsrg.tscor.stor

import java.io.Serializable

import org.apache.spark.edu.wpi.dsrg.tscor.config.LogConfig
import org.apache.spark.edu.wpi.dsrg.tscor.corr.HRepresentation
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.SizeEstimator

import scala.collection.immutable.HashMap

class VioPairOne(spark: SparkSession, savePath: String) extends Logging with Serializable {
  var patPartNum: Int = 0
  var vioPartNum: Int = 0
  var vioPid: HashMap[String, HashMap[Long, Int]] = HashMap.empty[String, HashMap[Long, Int]]

  def set(pats: Array[(Int, HRepresentation)], patPartNum: Int,
          vios: Array[(Int, HRepresentation)], vioPartNum: Int): Unit = {
    this.vioPartNum = vioPartNum
    this.patPartNum = patPartNum

    val patRdd = spark.sparkContext
      .parallelize(pats)
      .flatMap { case (vioMetaId, hrep) => {
        val pid = vioMetaId
        val meta = hrep.getMeta()
        hrep.getRids().map(rid => (meta, (rid, pid)))
      }
      }

    val vioRdd = spark.sparkContext
      .parallelize(vios)
      .flatMap { case (vioMetaId, hrep) => {
        val pid = vioMetaId + patPartNum
        val meta = hrep.getMeta()
        hrep.getRids().map(rid => (meta, (rid, pid)))
      }
      }

    val rdd = spark.sparkContext
      .union(patRdd, vioRdd)
      .groupByKey()
      .map { case (meta, iter) => (meta, HashMap(iter.toList: _*)) }

    val ridAry = rdd.collect()
    this.vioPid = HashMap(ridAry: _*)

    printLog("*** vioPairHashMap: %.2f M, data: %.2f M".format(
      Util.cvtByte2M(SizeEstimator.estimate(this.vioPid)),
      Util.cvtByte2M(SizeEstimator.estimate(ridAry))))
    savePartNum()
  }

  def set(vios: Array[(Int, HRepresentation)], vioPartNum: Int): Unit = {
    this.vioPartNum = vioPartNum
    this.patPartNum = 1
    val rdd = spark.sparkContext
      .parallelize(vios)
      .flatMap { case (vioMetaId, hrep) => {
        val meta = hrep.getMeta()
        hrep.getRids().map(rid => (meta, (rid, vioMetaId + this.patPartNum)))
      }
      }.groupByKey()
      .map { case (meta, iter) => (meta, HashMap(iter.toList: _*)) }

    val ridAry = rdd.collect()
    this.vioPid = HashMap(ridAry: _*)

    printLog("*** vioPairHashMap: %.2f M, data: %.2f M".format(
      Util.cvtByte2M(SizeEstimator.estimate(this.vioPid)),
      Util.cvtByte2M(SizeEstimator.estimate(ridAry))))
    savePartNum()
  }

  def getPartNum(): Int = {
    this.vioPartNum + this.patPartNum
  }

  def savePartNum(): Unit = {
    Util.checkAndRemovePath(this.savePath)
    spark.sparkContext
      .parallelize(Seq(this.vioPartNum, this.patPartNum))
      .coalesce(1)
      .saveAsTextFile(this.savePath)
    printLog("--> o-pattern: %d, o-misc %d, part-0 is reserved".format(
      this.patPartNum - 1,
      this.vioPartNum))
    printLog("--> save partNum to %s".format(this.savePath))
  }

  def get(meta: String): HashMap[Long, Int] = {
    this.vioPid.getOrElse(meta, HashMap.empty[Long, Int])
  }

  private[tscor] def printLog(content: String, isPrint: Boolean = true, error: Boolean = false): Unit = {
    val cfg = new LogConfig
    if (error) {
      Util.writeLog(content, cfg.logPath, false)
      logError(content)
    } else {
      Util.writeLog(content, cfg.logPath, isPrint)
    }
  }
}