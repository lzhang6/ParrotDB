package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import org.apache.spark.edu.wpi.dsrg.tscor.config.SynConfig
import org.apache.spark.edu.wpi.dsrg.tscor.util.{GroupOps, Util}
import org.apache.spark.internal.Logging
import org.apache.spark.mllib.random.RandomRDDs
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Row, SparkSession}

import scala.collection.mutable.ListBuffer
import scala.util.Random

object Synthetic extends Logging {
  def apply(spark: SparkSession, opType: String = "all"): Synthetic = {
    val cfg = SynConfig.getClass(true)
    val syn = new Synthetic(spark, cfg)

    return syn
  }
}

class Synthetic(spark: SparkSession, cfg: SynConfig) extends Serializable with Logging {
  val generator = new Random(1)

  def execute(standDev:Float): Unit = {
    this.generateOneRdd(standDev);
    this.addSchema();
    this.retrieveTs();
    this.retrieveTsRid()
  }

  def generateOneRdd(standDev:Float): Unit = {
    val patterns = generatePatterns()
    val metas = generateMetas()

    Util.checkAndRemovePath(cfg.savePath, cfg.logPath)
    val patterns_bc = spark.sparkContext.broadcast(patterns)

    for ((meta, idx) <- metas.zipWithIndex) {
      val path = cfg.savePath + "/" + cfg.meta + "=" + meta

      spark.sparkContext
        .parallelize(List.range(0, cfg.rcdNumPerPart))
        .map(rid => {
          val patternId = getPatternId(idx, generator.nextGaussian(), standDev)
          val tsPattern = patterns_bc.value(patternId)
          val ts = cvtPat2Ts(tsPattern)
          val tailAtr = generateStr(false)
          Row(rid.toLong, ts, tailAtr)
        }).coalesce(1)
        .saveAsObjectFile(path)

      printLog("--> finish %d / %d, save to %s".format(idx + 1, metas.length, path))
    }
  }

  def addSchema(): Unit = {
    val fields = List(
      //      StructField(cfg.meta, StringType, nullable = false),
      StructField(cfg.rid, LongType, nullable = false),
      StructField(cfg.rhs, ArrayType(FloatType, containsNull = false), nullable = false),
      StructField("other", StringType, nullable = true))

    val schema = StructType(fields)
    schema.printTreeString()
    Util.checkAndRemovePath(cfg.schemaPath)
    Util.saveSchema(spark, cfg.schemaPath, schema, cfg.logPath)
  }

  def retrieveTs(): Unit = {
    val filePaths = Util.getFileNextLevelDir(cfg.savePath)
    val idx_ts = 1
    val rddLB: ListBuffer[RDD[Seq[Float]]] = ListBuffer.empty[RDD[Seq[Float]]]

    Util.checkAndRemovePath(cfg.tsPath, cfg.logPath)

    for (filePath <- filePaths) {
      val tsRdd = spark.sparkContext
        .objectFile[Row](filePath)
        .map(row => row.getAs[Seq[Float]](idx_ts))
        .coalesce(1)

      rddLB += tsRdd
    }

    spark.sparkContext
      .union(rddLB.toList)
      .saveAsObjectFile(cfg.tsPath)

    printLog("--> save time series to %s".format(cfg.tsPath))
  }


  def retrieveTsRid(): Unit = {
    val filePaths = Util.getFileNextLevelDir(cfg.savePath)
    val idx_rid = 0
    val idx_ts = 1

    Util.checkAndRemovePath(cfg.tsridPath, cfg.logPath)

    for ((filePath, idx) <- filePaths.zipWithIndex) {
      val meta = filePath.split("/").last
      val savePath = cfg.tsridPath + "/" + meta

      try {
        spark.sparkContext
          .objectFile[Row](filePath)
          .map(row => Row(row.getAs[Long](idx_rid), row.getAs[Seq[Float]](idx_ts)))
          .coalesce(2)
          .saveAsObjectFile(savePath)
        printLog("--> finish %d / %d".format(idx + 1, filePaths.size))
      } catch {
        case e: Exception => printLog("--> exception in process %s\n %s".format(meta, e.toString))
      }
    }
  }

  private def generateMetas(): Array[String] = {
    val metas = List.range(0, cfg.patternNum, 1)
      .map(x => generateStr(true))
      .toArray

    printLog("--> generate %d metas".format(metas.length))

    metas
  }

  private def generateStr(isMeta: Boolean): String = {
    val strLen = if (isMeta) {
      10
    } else {
      cfg.textFieldSize * 1024 / 2
    }
    Random.alphanumeric.take(strLen).mkString("")
  }

  private def generatePatterns(): Array[Array[Float]] = {
    val rawPattern = RandomRDDs
      .normalVectorRDD(spark.sparkContext, cfg.patternNum, cfg.rhsDim, 1, 123)
      .map(x => Util.normCvt(x.toArray))
      .collect

    //    pats.map(x=> BaseOps.cvtTs2SketchPair(x._2, new SaxParameter(2,2,1))._1.toLongArray.mkString("-"))

    printLog("--> generate %d patterns".format(rawPattern.length))
    rawPattern
  }

  private def getPatternId(pid: Int, gausValue: Double, standDev: Float): Int = {
    val patternId = (pid + standDev * gausValue).toInt

    if (patternId >= 0) {
      patternId % cfg.patternNum
    } else {
      (patternId + cfg.patternNum) % cfg.patternNum
    }
  }

  private def cvtPat2Ts(pat: Array[Float]): Seq[Float] = {
    pat.clone().map(value => addNoise(value)).toSeq
  }

  private def addNoise(value: Float): Float = {
    //    val percentage = if (Random.nextFloat() > cfg.valuePercentage) 0 else 1
    val newValue = value + (Random.nextGaussian() * cfg.valueNoiseStrength).toFloat //* percentage

    if (value * newValue > 0) {
      newValue
    } else {
      value
    }
  }

  private[tscor] def printLog(content: String, isPrint: Boolean = true): Unit = {
    Util.writeLog(content, cfg.logPath, isPrint)
  }

  def model(minScope: Int, maxScope: Int): Float = {
    val patternNum = cfg.patternNum
    val recordNum = cfg.rcdNumPerPart
    val generator = new Random(1)
    var patternSize = 0.0F
    val Pid = 0

    var standDev = 0.0F
    var stop = false
    var priorFi = 1.0F

    for (dev <- minScope to maxScope if patternSize < 1.0F && !stop) {
      standDev = (dev / 10.0).toFloat
      val col = ListBuffer.empty[Int]

      for (i <- 0 until recordNum) {
        val gausValue = generator.nextGaussian()
        val patternId = getPatternId(Pid, gausValue, standDev, patternNum);
        val result = patternId % patternNum
        //      println("%3d, gausValue: %2.4f".format(result, gausValue))
        col += result
      }

      val patternPercent = spark.sparkContext
        .parallelize(col.toList)
        .map(x => (x, 1))
        .reduceByKey((a, b) => (a + b))
        .map { case (k, v) => (v.toFloat / recordNum, k) }
        .sortByKey(ascending = false)
        .collect()

      val patternPercentAll = patternPercent.map { case (k, v) => k / patternNum }
      patternSize = patternPercent.length.toFloat / patternNum
      val hmp = GroupOps.calEntropy(patternPercentAll) * patternNum
      val hp = GroupOps.calEntropyOnePercent(1.0F / patternNum) * patternNum
      val hm = GroupOps.calEntropyOnePercent(1.0F / patternNum) * patternNum

      val curFi = 1 - (hmp - hp) / hm
      printLog("++> standDev %2.2f, afi: %.3f, patternSize: %.4f, patternNumPerPartition: %3d"
        .format(standDev, curFi, patternSize, patternPercent.length))

      if (curFi > cfg.fi) {
        priorFi = curFi
      } else {
        stop = true
        printLog("==> Target fi: %.3f, PriorFi: %.3f, CurFi: %.3f, StandDev: %.3f\n"
          .format(cfg.fi, priorFi, curFi, standDev))

        patternPercent.foreach { case (v, k) => printLog("PId: %3d, percentage: %.5f ".format(k, v)) }
      }
    }
    return standDev
  }

  private def getPatternId(pid: Int, gausValue: Double, standDev: Float, patternNum: Int): Int = {
    val patternId = (pid + standDev * gausValue).toInt

    if (patternId >= 0) {
      patternId % patternNum
    } else {
      (patternId + patternNum) % patternNum
    }
  }
}