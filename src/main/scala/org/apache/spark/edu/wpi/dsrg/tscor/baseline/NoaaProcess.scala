package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import java.io.Serializable

import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Row, SparkSession}

import scala.collection.mutable.ListBuffer

object NoaaProcess {
  def apply(spark: SparkSession, opType: String = "all") = {
    val cfg = NoaaConfig.getClass(true)
    val noaa = new NoaaProcess(spark, cfg)

    opType match {
      case "rdd" => noaa.toOneRdd()
      case "schema" => noaa.addSchema()
      case "ts" => noaa.retrieveTsBatch()
      case "tsrid" => noaa.retrieveTsRid()
      case _ => noaa.execute()
    }
  }
}

class NoaaProcess(spark: SparkSession, cfg: NoaaConfig) extends Serializable with Logging {
  def execute(): Unit = {
    this.toOneRdd()
    this.addSchema()
    this.retrieveTs()
  }

  def toOneRdd(): Unit = {
    val filePaths = Util.getFileNextLevelDir(cfg.readPath)
    val idx_ts = 11

    for ((filePath, idx) <- filePaths.zipWithIndex) {
      val meta = filePath.split("/").last
      printLog("--> start %s".format(filePath))

      try {
        val savePath = cfg.savePath + "/" + meta
        Util.checkAndRemovePath(savePath, cfg.logPath)

        val toLong = udf[Long, String](_.toLong)

        spark.read
          .format("parquet")
          .load(filePath)
          .withColumn("nrid",
            toLong(regexp_replace(col("rid"), "999999-|-99999|-|9999", "")))
          .coalesce(1)
          .rdd
          .filter(row => !row.getAs[Seq[Float]](idx_ts)(0).isNaN)
          .saveAsObjectFile(savePath)

        printLog("--> finish %d / %d".format(idx + 1, filePaths.size))
      } catch {
        case e: Exception => printLog("--> exception in process %s\n %s".format(meta, e.toString))
      }
    }
  }

  def addSchema(): Unit = {
    val schema = Util.readSchema(spark, cfg.oldSchemaPath)
    val newSchema = schema.add("nrid", LongType)
    newSchema.printTreeString()
    Util.saveSchema(spark, cfg.newSchemaPath, newSchema, cfg.logPath)
  }

  def retrieveTsBatch(): Unit = {
    for (size <- cfg.sizes) {
      retrieveTsDEBUG(size)
    }
  }

  def retrieveTsDEBUG(noaaSize: Float): Unit = {
    val fileName = noaaSize match {
      case 0.5F => "noaa050"
      case 0.75F => "noaa075"
      case 1.0F => "noaa100"
      case 1.25F => "noaa125"
      case 1.5F => "noaa150"
      case _ => "noaa150"
    }
    val filePath = cfg.noaaPath + "data/" + fileName + ".txt"

    val filePaths = spark.sparkContext
      .textFile(filePath)
      .map(meta => (cfg.readPath + meta))
      .collect()

    val idx_ts = 11
    val rddLB: ListBuffer[RDD[Seq[Float]]] = ListBuffer.empty[RDD[Seq[Float]]]

    val tsSavePath = cfg.noaaPath + fileName + "/input-ts"
    Util.checkAndRemovePath(tsSavePath, cfg.logPath)

    for (filePath <- filePaths) {
      val tsRdd = spark.sparkContext
        .objectFile[Row](filePath)
        .map(row => row.getAs[Seq[Float]](idx_ts))
        .coalesce(1)

      rddLB += tsRdd
    }

    spark.sparkContext
      .union(rddLB.toList)
      .saveAsObjectFile(tsSavePath)

    printLog("--> save %.2f to %s".format(noaaSize, tsSavePath))
  }

  def retrieveTs(): Unit = {
    val filePaths = Util.getFileNextLevelDir(cfg.savePath)
    val idx_ts = 11
    val rddLB: ListBuffer[RDD[Seq[Float]]] = ListBuffer.empty[RDD[Seq[Float]]]
    Util.checkAndRemovePath(cfg.saveTsPath, cfg.logPath)

    for (filePath <- filePaths) {
      val tsRdd = spark.sparkContext
        .objectFile[Row](filePath)
        .map(row => row.getAs[Seq[Float]](idx_ts))
        .coalesce(1)

      rddLB += tsRdd
    }

    spark.sparkContext
      .union(rddLB.toList)
      .saveAsObjectFile(cfg.saveTsPath)

    printLog("--> save time series to %s".format(cfg.saveTsPath))
  }

  def retrieveTsRid(): Unit = {
    val filePaths = Util.getFileNextLevelDir(cfg.savePath)
    val idx_rid = 15
    val idx_ts = 11

    Util.checkAndRemovePath(cfg.saveTsRidPath, cfg.logPath)

    for ((filePath, idx) <- filePaths.zipWithIndex) {
      val meta = filePath.split("/").last
      val savePath = cfg.saveTsRidPath + "/" + meta

      try {
        spark.sparkContext
          .objectFile[Row](filePath)
          .map(row => Row(row.getAs[Long](idx_rid), row.getAs[Seq[Float]](idx_ts)))
          .coalesce(1)
          .saveAsObjectFile(savePath)
        printLog("--> finish %d / %d".format(idx + 1, filePaths.size))
      } catch {
        case e: Exception => printLog("--> exception in process %s\n %s".format(meta, e.toString))
      }
    }
  }

  private[tscor] def printLog(content: String, isPrint: Boolean = true): Unit = {
    Util.writeLog(content, cfg.logPath, isPrint)
  }
}