package org.apache.spark.edu.wpi.dsrg.tscor

import java.io.Serializable
import java.util.Calendar

import org.apache.spark.edu.wpi.dsrg.tscor.config.QryConfig
import org.apache.spark.edu.wpi.dsrg.tscor.corr.Sketch
import org.apache.spark.edu.wpi.dsrg.tscor.stor.{Global, Local, QueryMetric, VioPatLocal}
import org.apache.spark.edu.wpi.dsrg.tscor.util.{Evaluate, QryData, Util}
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

import scala.collection.mutable
import scala.collection.mutable.ListBuffer

object Query extends Serializable with Logging {
  def apply(spark: SparkSession): Unit = {
    val cfg = QryConfig.getClass(true)
    val query = new Query(spark, cfg)
    query.knn()
  }
}

class Query(spark: SparkSession, cfg: QryConfig) extends Serializable with Logging {
  var global = Global(spark)

  def knn(): Unit = {
    global.load(cfg)
    val tsRcds = fetchLabel(cfg.knnNum, cfg.knnK)
    val result = ListBuffer.empty[(Array[Long], Array[Long])]
    val startTime = Calendar.getInstance().getTime().getTime

    val qmLB = ListBuffer.empty[QueryMetric]

    for (((dsQuery, ground_truth_List), idx) <- tsRcds.zipWithIndex) {
      printLog("--> %d / %d".format(idx + 1, tsRcds.length))

      val (query_result_List, queryMetric) = process_one_query(dsQuery)
      //      println("\t Truth : %s".format(ground_truth_List.mkString("-")))
      //      println("\t Result: %s".format(query_result_List.mkString("-")))

      result += ((query_result_List, ground_truth_List))

      qmLB += queryMetric

      val recall_one = Evaluate.callRecall(query_result_List, ground_truth_List)
      val error_one = Evaluate.calErrorRatio(query_result_List, ground_truth_List)
      printLog("++> recall %.5f, error %.5f\n".format(recall_one, error_one))
    }

    val duration = Calendar.getInstance().getTime().getTime - startTime
    Evaluate.knn(result.toList, duration, cfg.knnK, qmLB.toArray)
  }

  def process_one_query(dsQuery: Array[Short]): (Array[Long], QueryMetric) = {
    val (localRdds, global_level) = get_pattern_and_o_pattern(dsQuery)
    val vioRdds = get_o_mis(dsQuery)

    val localComsCache = spark.sparkContext
      .union(localRdds, vioRdds)
      .flatMap { case (meta, levelRids) => {
        levelRids.flatMap { case (level, rids) => rids.map(rid => (meta + "/" + rid / cfg.sketchCfg.blockSize, (level, rid))) }
      }
      }.groupByKey()
      .cache()

    val localComsCacheSize = localComsCache
      .map { case (metaBlockId, levelRids) => (metaBlockId, levelRids.toList.map { case (level, rid) => (level, 1) }) }
      .collect()

    var local_level = cfg.startRadius - 1
    var candidate_num = 0
    var metaPidNum = Array.empty[String]

    do {
      local_level += 1
      val block_temp_init = localComsCacheSize
        .map { case (metaBlockId, distRids) => {
          val ridNum = distRids
            .filter { case (level, ridSize) => level <= local_level }
            .map(_._2).sum
          (ridNum, metaBlockId)
        }
        }.filter(_._1 != 0)
        .sortWith(_._1 > _._1)

      val block_temp = if (local_level < global_level) {
        block_temp_init
          .filter { case (num, block_id) => num >= (cfg.knnK * cfg.blockThreshold).toInt }
      }
      else {
        block_temp_init
      }

      metaPidNum = block_temp.map(_._2)
      candidate_num = block_temp.map(_._1).sum

      //      printLog("DEBUG==> local radius: %d,  candidate: %d/%d"
      //        .format(local_level, candidate_num, cfg.knnK))

    } while (candidate_num < cfg.knnK)

    val block_access_num = metaPidNum.length

    printLog("==> local radius: %d, block: %d, candidate: %d/%d"
      .format(local_level, block_access_num, candidate_num, cfg.knnK))

    //    block_DEBUG.sortWith(_._1 > _._1).foreach { case (nbr, block_id) => println("\t block: %s, %d".format(block_id, nbr)) }

    val hs = mutable.HashSet(metaPidNum: _*)
    val localComs = localComsCache
      .filter { case (metaPid, iter) => hs.contains(metaPid) }
      .map { case (metaPid, iter) => (metaPid, iter.toArray.filter(_._1 <= local_level).map(_._2)) }
      .collect()

    val qd = new QryData(spark)
    val query_result_list = if (cfg.dimCfg.height != 1) {
      qd.knn_matric(cfg.dataPath, localComs, dsQuery, cfg.knnK)
    } else {
      qd.knn_vector(cfg.dataPath, localComs, dsQuery, cfg.knnK)
    }

    val qm = QueryMetric(block_access_num, candidate_num, global_level, local_level)

    (query_result_list, qm)
  }


  def get_pattern_and_o_pattern(dsQuery: Array[Short]): (RDD[(String, Array[(Int, Array[Long])])], Int) = {
    val sketch = Sketch.cvt(dsQuery, cfg.dimCfg, cfg.sketchCfg)
    val (metaPathLpats, global_level) = global.knn(sketch, cfg)

    //    for (elem <- metaPathLpats) {
    //      println(elem._1, elem._3.map(_.weight).mkString("-"))
    //    }

    val localRddLB = ListBuffer.empty[RDD[(String, Array[(Int, Array[Long])])]]

    for ((meta, path, lpats) <- metaPathLpats) {
      val localRdd = if (meta.contains("vioPat")) {
        spark.sparkContext
          .objectFile[(String, VioPatLocal)](path)
          .flatMap { case (meta, vioPatLocal) => vioPatLocal.get_o_pattern_with_level(sketch) }
      } else {
        spark.sparkContext
          .objectFile[(String, Local)](path)
          .map { case (meta, local) => {
            val distWithRids = local.knnWithLevel(lpats, sketch, cfg.sketchCfg.bitLen)
            (meta, distWithRids)
          }
          }
      }
      localRddLB += localRdd
    }

    (spark.sparkContext.union(localRddLB.toList), global_level)
  }

  private def get_o_mis(dsQuery: Array[Short]): RDD[(String, Array[(Int, Array[Long])])] = {
    val sketch = Sketch.cvt(dsQuery, cfg.dimCfg, cfg.sketchCfg)
    val o_mis_paths = Util.getFileNextLevelDir(cfg.vioVbfPath)
    val vioRdds = ListBuffer.empty[RDD[(String, Array[(Int, Array[Long])])]]

    for (o_misc_path <- o_mis_paths) {
      val vioRdd = spark.sparkContext
        .objectFile[VioPatLocal](o_misc_path)
        .flatMap(vioPatLocal => vioPatLocal.get_o_misc(sketch, cfg.radius * 2))

      vioRdds += vioRdd
    }

    spark.sparkContext.union(vioRdds.toList)
  }

  private def fetchLabel(num: Int, topK: Int): Array[(Array[Short], Array[Long])] = {
    spark.sparkContext.objectFile[(Array[Short], Array[Long])](cfg.knnLabelPath)
      .take(num)
      .map { case (qTs, values) => (qTs, values.take(topK)) }
  }

  private def printLog(content: String, isPrint: Boolean = true): Unit = {
    Util.writeLog(content, cfg.logPath, isPrint)
  }
}