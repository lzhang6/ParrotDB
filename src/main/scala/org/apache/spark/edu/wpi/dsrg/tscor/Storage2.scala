package org.apache.spark.edu.wpi.dsrg.tscor

import java.io.Serializable

import org.apache.spark.TaskContext
import org.apache.spark.edu.wpi.dsrg.tscor.config.StoConfig
import org.apache.spark.edu.wpi.dsrg.tscor.corr.{HPattern, HRepresentation, LPattern}
import org.apache.spark.edu.wpi.dsrg.tscor.stor._
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util.checkAndRemovePath
import org.apache.spark.edu.wpi.dsrg.tscor.util._
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql._
import org.apache.spark.storage.StorageLevel

import scala.collection.immutable.HashMap
import scala.collection.mutable.ListBuffer

object Storage2 extends Serializable {
  def apply(spark: SparkSession, radius: Int, epsilon: Float): Unit = {
    val cfg = StoConfig.getClass(true);
    val storage = new Storage2(spark, cfg, radius, epsilon);
    storage.execute()
  }
}

class Storage2(spark: SparkSession, cfg: StoConfig, radius: Int, epsilon: Float) extends Logging with Serializable {

  def execute(): Unit = {
    printLog("--> start construct storage, radius %d, epsilon: %.3f".format(radius, epsilon))
    val dl = new DataLoader(spark)
    val patVioRdd = dl.readStorageData(cfg, radius, epsilon)
      .persist(StorageLevel.MEMORY_AND_DISK)

    constLocal(patVioRdd)
    constViolation(patVioRdd)
    constGlobal()

    reportStorageSize()
    printLog("--> finish construction storage")
  }

  def constLocal(patVioRdd: RDD[(String, Long, Local, Array[HRepresentation], Array[LPattern])]): Unit = {
    printLog("--> start construct LocalStruct")

    // save meta to partitionId
    val meta2Ids = patVioRdd
      .map(_._1)
      .zipWithIndex()
      .map(x => (x._1, x._2.toInt + 1))
      .collect()

    val meta2Locals = meta2Ids.map(x => (x._1, x._2)).toList
    checkAndRemovePath(cfg.meta2LocalIdPath, cfg.logPath)
    spark.sparkContext
      .parallelize(meta2Locals)
      .coalesce(1)
      .saveAsObjectFile(cfg.meta2LocalIdPath)
    printLog("--> save meta2local to %s".format(cfg.meta2LocalIdPath))

    // dump Local Struct
    val hm: HashMap[String, Int] = HashMap(meta2Ids: _*)

    val pt = new LocalPartitioner(hm)
    checkAndRemovePath(cfg.localPath, cfg.logPath)
    patVioRdd
      .map { case (meta, rcdNum, local, hvios, lpats) => (meta, local) }
      .partitionBy(pt)
      .saveAsObjectFile(cfg.localPath)
    printLog("--> save local to %s".format(cfg.localPath))

    // save as temp for Global Index
    val temPath = cfg.outputPath + "/tempPattern"
    checkAndRemovePath(temPath, cfg.logPath)
    patVioRdd
      .map { case (meta, rcdNum, local, hvios, lpats) => (meta, lpats) }
      .saveAsObjectFile(temPath)
    printLog("--> save temp pattern to %s".format(temPath))

    printLog("--> finish construct LocalStruct\n")
  }

  def constViolation(patVioRdd: RDD[(String, Long, Local, Array[HRepresentation], Array[LPattern])]): Unit = {
    val vioPair = new VioPairOne(spark, cfg.partNumPath)
    val (isLarge, vioNum) = isVioLarge(patVioRdd)

    if (isLarge) {
      val vioPatVio = vioGroupingDistribute(patVioRdd, vioNum)
      val (patId, patPartNum) = vioLocal(vioPatVio._2)
      val (vioId, vioPartNum) = vioVioSplit(vioPatVio._3)

      vioPair.set(patId, patPartNum, vioId, vioPartNum)
    } else {
      val vioId = vioVioSmall(patVioRdd)
      vioPair.set(vioId, 1)
    }
  }

  private[tscor] def isVioLarge(patVioRdd: RDD[(String, Long, Local, Array[HRepresentation], Array[LPattern])]): (Boolean, Long) = {
    val vioNum = patVioRdd.flatMap(_._4.map(_.freq)).sum().toLong
    val totalNum = patVioRdd.map(_._2).sum().toLong
    val isLarge = vioNum > cfg.vioNumPerSplit
    printLog("--> total num: %d, violation num: %d, percent: %.3f".format(totalNum, vioNum, (vioNum * 1.0F) / totalNum))
    printLog("--> violation: %s, threshold: %d".format(if (isLarge) "LARGE" else "SMALL", cfg.vioNumPerSplit))

    (isLarge, vioNum)
  }

  private[tscor] def vioGroupingDistribute(patVioRdd: RDD[(String, Long, Local, Array[HRepresentation], Array[LPattern])], vioNum: Long):
  (Long, Array[HPattern], Array[HRepresentation]) = {

    val vioEpsilon = cfg.vioNumPerSplit * epsilon / vioNum
    printLog("--> start construct Violations[distribute]: LARGE, radius:%d, vioEpsilon:%.3f".format(radius, vioEpsilon))

    val sortHrepAry = patVioRdd
      .flatMap[HRepresentation] { case (meta, rcdNum, local, hreps, lpats) =>
        hreps.map(hrep => {
          hrep.setMeta(meta);
          hrep
        })
      }.sortBy(_.freq, false)
      .persist(StorageLevel.MEMORY_AND_DISK)

    val totalNum = sortHrepAry.map(_.freq).collect().sum

    //    logError("*** violation, sortHrepAry.size: %d".format(sortHrepAry.count()))

    // single machine works to get the pivots for distributed process
    val topSortHrepAry = sortHrepAry.take((cfg.vioNumPerSplit * 0.2).toInt)
    //    printDebug("topSortHrepAry", SizeEstimator.estimate(topSortHrepAry))

    val lpats = GroupOps.selectInitialPatternForViolation(topSortHrepAry, radius, vioEpsilon)
    val bcLpats = spark.sparkContext.broadcast(lpats)

    val tempVios = sortHrepAry
      .mapPartitions(iter => GroupOps.vioJoinSplit(iter, bcLpats.value, radius))
      .persist(StorageLevel.MEMORY_AND_DISK)

    val hpats = tempVios.flatMap(_._1).groupByKey().map { case (id, iter) => {
      val hpats = iter.toArray
      val baseH = hpats(0).base
      val weightH = hpats.map(_.weight).sum
      val radiusH = hpats(0).radius
      val hrepsH = hpats.flatMap(_.getReps())
      new HPattern(baseH, weightH, radiusH, hrepsH)
    }
    }.collect()
    //    printDebug("hpats", SizeEstimator.estimate(hpats))

    val hreps = tempVios.flatMap(_._2).collect()
    //    printDebug("hreps", SizeEstimator.estimate(hreps))

    sortHrepAry.unpersist()
    tempVios.unpersist()

    GroupOps.splitPatVioWithRid(totalNum, vioEpsilon, hreps, hpats)
  }

  private[tscor] def vioLocal(vioPat: Array[HPattern]):
  (Array[(Int, HRepresentation)], Int) = {
    /** 1. save Pattern-V into tempPath for global index
      * 2. construct and save Local to localVioPath
      * 3. return (m-bin)-> patColName for data layout process
      */

    //    1. save Pattern-V into tempPath for global index
    printLog("--> start construct LocalStruct for violations")

    val vioPatRdd = spark.sparkContext
      .parallelize[HPattern](vioPat)
      .zipWithIndex
      .map { case (hpat, id) => (hpat, id + 1) }
      .persist(StorageLevel.MEMORY_AND_DISK_SER_2)

    val tempPath = cfg.outputPath + "/tempPatternVio"
    checkAndRemovePath(tempPath, cfg.logPath)
    vioPatRdd.map { case (hpat, id) => ("vioPat" + id.toString, hpat.getLPattern()) }
      .saveAsObjectFile(tempPath)
    printLog("--> save Pattern-V to %s".format(tempPath))

    //    2. construct and save Local to localVioPath
    val partitionNum = if (vioPat.length != 0) {
      val partNum = vioPatRdd.map(_._2).max().toInt + 1
      val pt = new LocalVioPartitioner(partNum)

      //      printLog("--> vioLocal Pid Scope is (1,%d), vioLocal number is %d".format(partNum-1, partNum))

      checkAndRemovePath(cfg.vioLocalPath, cfg.logPath)
      vioPatRdd.map { case (pat, idx) => {
        val vioPatName = "vioPat" + idx.toString;
        (vioPatName, VioPatLocal.apply(pat.getReps()))
      }
      }.partitionBy(pt)
        .saveAsObjectFile(cfg.vioLocalPath)

      printLog("--> save vioLocalStruct to %s".format(cfg.vioLocalPath))
      printLog("--> finish construct vioLocalStruct\n")

      partNum
    } else {
      printLog("--> no vio pattern exists")
      1
    }

    //    3. return (m-bin)-> patColName for data layout process
    val mRidPatId = vioPatRdd.flatMap { case (hpat, id) => {
      val hreps = hpat.getReps()
      hreps.map(hrep => (id.toInt, hrep))
    }
    }.collect()
    vioPatRdd.unpersist()

    (mRidPatId, partitionNum)
  }

  private[tscor] def vioVioSplit(violations: Array[HRepresentation]):
  (Array[(Int, HRepresentation)], Int) = {
    /** 1. split violation to same size block
      * 2. construct and save VBF
      * 3. return (m-bin)-> vioColName for data layout process
      */

    //    1. split violation to same size block
    printLog("--> start split violation of violations")

    val vioRcdNum = violations.map(_.freq).sum
    val splitNum = math.ceil(vioRcdNum.toFloat / cfg.vioNumPerSplit).toInt

    printLog("--> vioVioSplit number: %d, vioVio number: %d".format(splitNum, vioRcdNum))

    val pidHrepRdd = spark.sparkContext
      .parallelize(violations)
      .repartition(splitNum)
      .persist(StorageLevel.MEMORY_AND_DISK_SER_2)

    //    2. construct and save VBF
    checkAndRemovePath(cfg.vioVbfPath, cfg.logPath)

    pidHrepRdd
      .mapPartitions(iter => {
        Iterator(VioPatLocal.apply(iter.toArray))
      })
      .saveAsObjectFile(cfg.vioVbfPath)

    printLog("--> save vio VBF to %s".format(cfg.vioVbfPath))
    printLog("--> finish VBF construction\n")

    //    3. return (m-bin)-> vioColName for data layout process
    val mRidVioId = pidHrepRdd
      .map(hrep => (TaskContext.getPartitionId(), hrep))
      .collect()

    pidHrepRdd.unpersist()

    (mRidVioId, splitNum)
  }

  private[tscor] def vioVioSmall(patVioRdd: RDD[(String, Long, Local, Array[HRepresentation], Array[LPattern])]):
  Array[(Int, HRepresentation)] = {
    /** 1. construct and save VBF
      * 2. return (m-bin)-> vioColName for data layout process
      */
    printLog("--> start package violations into one partition: SMALL")

    //    1. package all records into one partition and construct VBF
    val pidHrepRdd = patVioRdd
      .flatMap { case (meta, rcdNum, local, hreps, lpats) => hreps.map(hrep => {
        hrep.setMeta(meta);
        hrep
      })
      }
      .coalesce(1)
      .persist(StorageLevel.MEMORY_AND_DISK_SER_2)

    checkAndRemovePath(cfg.vioVbfPath, cfg.logPath)

    pidHrepRdd.mapPartitions(iter => {
      Iterator(VioPatLocal.apply(iter.toArray))
    }).saveAsObjectFile(cfg.vioVbfPath)

    printLog("--> save vio VBF to %s".format(cfg.vioVbfPath))
    printLog("--> finish VBF construction\n")

    //    2. return (m-bin)-> vioColName for data layout process
    val mRidVioId = pidHrepRdd
      .map(hrep => (TaskContext.getPartitionId(), hrep))
      .collect()

    pidHrepRdd.unpersist()
    mRidVioId
  }

  def constGlobal(): Unit = {
    printLog("--> start to construct global index.")

    val lb = ListBuffer.empty[RDD[(String, LPattern)]]

    val patTempPath = cfg.outputPath + "/tempPattern";
    if (Util.hdfsDirExists(patTempPath)) {
      val metPatRdd = spark.sparkContext
        .objectFile[(String, Array[LPattern])](patTempPath)
        .flatMap { case (meta, pats) => pats.map(pat => (meta, pat)) }
      lb += metPatRdd
    }

    val vioPatTempPath = cfg.outputPath + "/tempPatternVio";
    if (Util.hdfsDirExists(vioPatTempPath)) {
      val metPatVioRdd = spark.sparkContext
        .objectFile[(String, LPattern)](vioPatTempPath)
      lb += metPatVioRdd
    }

    val patsRdd = spark.sparkContext.union(lb.toList)

    val global = Global.apply(spark)
    global.construct(patsRdd, cfg)

    checkAndRemovePath(patTempPath, cfg.logPath)
    checkAndRemovePath(vioPatTempPath, cfg.logPath)
    printLog("--> finish constructing global index.\n")
  }


  def reportStorageSize(): Unit = {
    val globalSize = Util.getDirSizeM(cfg.globalPath)
    val localSize = Util.getDirSizeM(cfg.localPath)
    val vioLocalSize = Util.getDirSizeM(cfg.vioLocalPath)
    val vioVbfSize = Util.getDirSizeM(cfg.vioVbfPath)

    val content = ("\n==> Size Report" +
      "\n GlobalIndex     \t %.3f M" +
      "\n LocalIndex      \t %s" +
      "\n vioLocalLocal   \t %s" +
      "\n vioVbfLocal     \t %s").format(
      globalSize,
      Util.toProperUnit(localSize),
      Util.toProperUnit(vioLocalSize),
      Util.toProperUnit(vioVbfSize)
    )

    printLog(content)
  }

  private def printLog(content: String, isPrint: Boolean = true, error: Boolean = false): Unit = {
    if (error) {
      Util.writeLog(content, cfg.logPath, isPrint = false)
      logError(content)
    } else {
      Util.writeLog(content, cfg.logPath, isPrint)
    }
  }
}