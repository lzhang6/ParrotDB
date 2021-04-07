package org.apache.spark.edu.wpi.dsrg.tscor.stor

import org.apache.spark.edu.wpi.dsrg.tscor.config.{LogConfig, QryConfig, StoConfig}
import org.apache.spark.edu.wpi.dsrg.tscor.corr.LPattern
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util.checkAndRemovePath
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

import scala.collection.immutable.HashMap

object Global extends Serializable {
  def apply(spark: SparkSession): Global = {
    new Global(spark)
  }
}

class Global(spark: SparkSession) extends Logging with Serializable {
  val logCfg = new LogConfig()
  var global: Array[(LPattern, String)] = Array.empty[(LPattern, String)];
  var meta2LocalIdHm: HashMap[String, Int] = HashMap.empty[String, Int]

  def construct(metPatRdd: RDD[(String, LPattern)], cfg: StoConfig): Unit = {
    checkAndRemovePath(cfg.globalPath, cfg.logPath)
    metPatRdd.map(x => (x._2, x._1))
      .coalesce(1)
      .saveAsObjectFile(cfg.globalPath)
    printLog("--> save global Table to %s".format(cfg.globalPath))
  }

  def load(cfg: QryConfig): Unit = {
    if (Util.hdfsDirExists(cfg.globalPath)) {
      try {
        global = spark.sparkContext
          .objectFile[(LPattern, String)](cfg.globalPath)
          .collect()

        meta2LocalIdHm = loadMeta2LocalId(cfg)
        printLog("--> load global index")
      } catch {
        case e: Exception => printLog("++> error to load table and idMetList%s".format(e.toString));
      }
    } else {
      printLog("--> %s doesn't exist".format(cfg.globalPath))
    }
  }

  def knn(sketch: Array[Byte],
          cfg: QryConfig): (Array[(String, String, Array[LPattern])], Int) = {
    if (global.isEmpty)
      load(cfg)

    var targetRadius = cfg.radius - 1
    var recordNum = 0L

    val global_with_dist = global.map(pattern => (Util.calL1Norm(pattern._1.base, sketch), pattern))

    do {
      targetRadius += 1
      recordNum = global_with_dist
        .filter(dist_pattern => dist_pattern._1 <= targetRadius)
        .map(_._2._1.weight).sum
    } while (recordNum <= cfg.knnK)

    val metaPathLpats = global_with_dist
      .filter(dist_pattern => dist_pattern._1 <= targetRadius)
      .map { case (dist, (lpat, meta)) => (meta, lpat) }
      .groupBy(_._1)
      .map { case (meta, meta_lpats) => {
        val localPath: String = if (meta.contains("vioPat")) {
          val vioId = meta.drop(6).toInt
          Util.cvtPId2Path(cfg.vioLocalPath, vioId) //get local struct path;
        } else {
          val patId = this.meta2LocalIdHm.get(meta)
          patId match {
            case Some(idx) => {
              Util.cvtPId2Path(cfg.localPath, idx)
            };
            case _ => {
              "error, can't find meta in the meta2LocalId HashMap"
            };
          };
        };
        (meta, localPath, meta_lpats.map(_._2))
      }
      }.toArray

    printLog("==> global radius: %d/%d, DSP: %d, candidate: %d/%d".format(targetRadius, cfg.radius, metaPathLpats.length, recordNum, cfg.knnK))

    (metaPathLpats, targetRadius)
  }

  private def loadMeta2LocalId(cfg: QryConfig): HashMap[String, Int] = {
    val meta2Local = spark.sparkContext.objectFile[(String, Int)](cfg.meta2LocalIdPath).collect()
    val hm: HashMap[String, Int] = HashMap(meta2Local: _*)
    //    printLog("--> load meta2Local at %s".format(cfg.meta2LocalIdPath))
    printLog("--> load meta2Local")

    hm
  }

  private def printLog(content: String): Unit = {
    Util.writeLog(content, logCfg.logPath, true)
  }
}