package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import java.io.Serializable

import org.apache.spark.edu.wpi.dsrg.tscor.config.TrafficConfig
import org.apache.spark.edu.wpi.dsrg.tscor.corr.Sketch
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

import scala.collection.immutable.HashMap

object ToObject {
  def apply(spark: SparkSession, datasetName: String): Unit = {
    val cfg = TrafficConfig.getClass(isPrint = true)
    val run = new ToObject(spark, cfg)

    if (datasetName.toLowerCase.contains("traffic")) {
      run.cvt_traffic()
    } else {
      run.cvt_us_gpp()
    }
  }
}

class ToObject(spark: SparkSession, cfg: TrafficConfig) extends Serializable with Logging {
  def cvt_traffic(): Unit = {
    val partitionPaths = Util.getFileNextLevelDir(cfg.readPath)

    val partitionNum = spark.sparkContext.textFile(cfg.saveVectorPath).map(line => {
      val value = line.split("/")
      (value(0), (math.ceil(value(1).toDouble / cfg.sketchCfg.blockSize)).toInt)
    }).collect()

    val partitionHm = HashMap(partitionNum: _*)

    for ((partitionPath, idx) <- partitionPaths.zipWithIndex) {
      val meta = partitionPath.split("/").last
      val pNum = partitionHm.getOrElse(meta, 10)
      val partitioner = new DataPartitioner(pNum, cfg.sketchCfg.blockSize)

      spark.sparkContext
        .wholeTextFiles(partitionPath)
        .map { case (itemPath, item) => Sketch.parse(item, cfg.dimCfg, cfg.sketchCfg) }
        .filter(_._1)
        .zipWithIndex().map { case (valueBool, id) => (id, valueBool._2) }
        .partitionBy(partitioner)
        .saveAsObjectFile(cfg.saveDataPath + "/" + meta)

      Util.writeLog("==> finish %d/%d: %s: %d".format(idx + 1, partitionPaths.length, meta, pNum), cfg.logPath, true)
    }
  }

  //  def cvtOneRdd2(): Unit = {
  //    val partitionPaths = Util.getFileNextLevelDir(cfg.readPath)
  //    for ((partitionPath, idx) <- partitionPaths.zipWithIndex) {
  //      val meta = partitionPath.split("/").last
  //      val pNum = math.ceil(907.0 / cfg.sketchCfg.blockSize).toInt
  //      val partitioner = new DataPartitioner(pNum, cfg.sketchCfg.blockSize)
  //
  //      spark.sparkContext
  //        .wholeTextFiles(partitionPath)
  //        .map { case (itemPath, item) => item.split("\n").map(line => line.split(",").map(_.toShort)).map(x =>
  //          x.map(y => {
  //            if (y > 600) {
  //              600.toShort
  //            }
  //            else {
  //              y
  //            }
  //          })
  //        )
  //        }
  //        .zipWithIndex()
  //        .map { case (valueBool, id) => (id, valueBool) }
  //        .partitionBy(partitioner)
  //        .saveAsObjectFile(cfg.saveDataPath + "/" + meta)
  //
  //      Util.writeLog("==> finish %d/%d: %s: %d".format(idx + 1, partitionPaths.length, meta, pNum), cfg.logPath, true)
  //    }
  //  }

  def cvt_us_gpp(): Unit = {
    val partitionPaths = Util.getFileNextLevelDir(cfg.readPath)

    for ((partitionPath, idx) <- partitionPaths.zipWithIndex) {
      val meta = partitionPath.split("/").last
      val rcdNum = Util.getFileNum(partitionPath)
      val pNum = math.ceil(rcdNum * 1.0 / cfg.sketchCfg.blockSize).toInt
      //      println(meta, rcdNum, pNum)

      val partitioner = new DataPartitioner(pNum, cfg.sketchCfg.blockSize)

      spark.sparkContext
        .wholeTextFiles(partitionPath)
        .map { case (itemPath, item) => GppConvert.cvt_with_bound(item, cfg.dimCfg, cfg.gpp_bound)
        }
        .zipWithIndex()
        .map { case (value, id) => (id, value) }
        .partitionBy(partitioner)
        .saveAsObjectFile(cfg.saveDataPath + "/" + meta)

      Util.writeLog("==> finish %d/%d: %s: %d,%d".format(idx + 1,
        partitionPaths.length, meta, pNum, rcdNum), cfg.logPath, true)
    }
  }

  //  def DEBUG_us_gpp(): Unit = {
  //    val partitionPaths = Util.getFileNextLevelDir(cfg.readPath)
  //
  //    val LB = ListBuffer.empty[RDD[Float]]
  //
  //    for ((partitionPath, idx) <- partitionPaths.zipWithIndex) {
  //      val meta = partitionPath.split("/").last
  //      val pNum = math.ceil(Util.getFileNum(partitionPath) / cfg.sketchCfg.blockSize).toInt
  //      val partitioner = new DataPartitioner(pNum, cfg.sketchCfg.blockSize)
  //
  //      val rdd = spark.sparkContext
  //        .wholeTextFiles(partitionPath)
  //        .flatMap { case (itemPath, item) => GppConvert.DEBUG(item, cfg.dimCfg)
  //        }
  //
  //      LB += rdd
  //    }
  //
  //    val tempRdd = spark.sparkContext.union(LB.toList)
  //      .map(v => ("%.1f".format(v), 1))
  //      .reduceByKey((a, b) => a + b).cache()
  //
  //    val rcdNum = tempRdd.map(_._2).sum()
  //
  //    val p = tempRdd
  //      .map { case (k, v) => (k.toFloat, "%.5f".format(v * 1.0 / rcdNum)) }
  //      .sortByKey()
  //      .collect()
  //
  //    p.foreach(e => println(e._1, e._2))
  //  }
}