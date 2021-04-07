package org.apache.spark.edu.wpi.dsrg.tscor.util

import java.io._
import java.net.URI
import java.text.SimpleDateFormat
import java.util
import java.util.Calendar

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.edu.wpi.dsrg.tscor.config.{LogConfig, QryConfig}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._

import scala.collection.mutable.{ArrayBuffer, HashMap, ListBuffer}
import scala.io.Source
import scala.math._
import scala.util.Try
import scala.util.control.Breaks.{break, breakable}

object Util extends Logging {
  def readConfigFile(configPath: String): Map[String, String] = {
    val stuff: Array[String] = readFile(configPath)
    var content = HashMap.empty[String, String]
    val sep = "="

    for (line <- stuff if (line.contains(sep) && !line.contains("#"))) {
      try {
        val t = line.split(sep)
        content += (t(0) -> t(1))
      } catch {
        case e: Exception => println("==> %s can't parse %s".format(line.toString, e.toString))
      }
    }

    content.toMap
  }

  def writeLog(content: String, logFileName: String, isPrint: Boolean = true): Unit = {
    checkDir(new File(logFileName))

    try {
      val file = new File(logFileName)
      val writer = new PrintWriter(new FileOutputStream(file, true))
      val time = getCurrentTime()

      if (content.contains("Configuration")) {
        writer.append("\n" + "-*" * 15 + time + "-*" * 15 + "\n")
      }

      writer.append(time + content + "\n")
      if (isPrint) {
        println(time + content)
      }
      writer.close()
    } catch {
      case e: java.lang.NullPointerException => logError(e.toString)
    }
  }

  private def getCurrentTime(): String = {
    val timeFormat = new SimpleDateFormat("HH:mm:ss - MM.dd.yyyy - z")
    val now = Calendar.getInstance().getTime()
    timeFormat.format(now)
  }

  private def checkDir(file: File): Unit = {
    val dir = new File(file.getParent)
    if (!dir.exists()) {
      dir.mkdir()
    }
  }

  def getFileNextLevelDir(path: String): List[String] = {
    val fs = FileSystem.get(new URI(path), new Configuration())
    val fileStatus = fs.listStatus(new Path(path))

    val fileList = ListBuffer.empty[String]

    for (f <- fileStatus) {

      val fileName = f.getPath.toString

      if (!fileName.contains("_SUCCESS")) {
        fileList += fileName
      }
    }

    fileList.toList
  }

  def getFileNum(path: String): Int = {
    val fileList = getFileNextLevelDir(path)
    fileList.size
  }

  private def readFile(path: String): Array[String] = {
    var stuff: Array[String] = null

    try {
      val file = Source.fromFile(path)
      stuff = file.getLines().toArray
      file.close()
    } catch {
      case e1: FileNotFoundException => logError(path + e1.toString)
      case e2: IOException => logError(path + e2.toString)
        System.exit(0)
    }

    stuff
  }

  def fetchBoolFromString(input: String): Boolean = {
    val content = input.trim.toLowerCase
    if (content == "true" || content == "yes") true
    else false
  }

  def calL1Norm(left: Array[Byte], right: Array[Byte]): Int = {
    val p = left zip right
    p.map(x => (math.abs(x._1 - x._2)).toInt).sum
  }

  def cvtByte2M(size: Long): Float = {
    size / (1024 * 1024).toFloat
  }

  def floatScopeToList(start: Float, end: Float, interval: Float = 0.01F): List[Float] = {
    require(end >= start, "end >= start")
    ((start * 100).toInt to (end * 100).toInt by (interval * 100).toInt).map(x => x.toFloat / 100).toList
  }

  def hdfsDirExists(path: String): Boolean = {
    val fs = FileSystem.get(new URI(path), new Configuration())
    val exists = try {
      fs.exists(new Path(path))
    } catch {
      case e: java.net.ConnectException => {
        logError(e.toString)
        false
      }
    }

    return exists
  }

  def hdfsDeleteDir(path: String, logPath: String): Unit = {
    val fs = FileSystem.get(new URI(path), new Configuration())
    if (fs.exists(new Path(path))) {
      writeLog("--> delete existing file %s".format(path), logPath, true)
      fs.delete(new Path(path), true)
    }
  }

  def hdfsMakeDir(path: String): Unit = {
    val fs = FileSystem.get(new URI(path), new Configuration())
    if (!fs.exists(new Path(path))) {
      fs.mkdirs(new Path(path))
    }
  }

  private[tscor] def checkAndRemovePath(path: String, logPath: String): Unit = {
    if (Util.hdfsDirExists(path))
      Util.hdfsDeleteDir(path, logPath)
  }

  private[tscor] def checkAndRemovePath(path: String): Unit = {
    if (Util.hdfsDirExists(path)) {
      val log = new LogConfig()
      Util.hdfsDeleteDir(path, log.logPath)
    }
  }

  def readSchema(spark: SparkSession, path: String): StructType = {
    require(hdfsDirExists(path), "%s doesn't exist.".format(path))

    val loadedSchema: Option[StructType] = spark.sparkContext.textFile(path)
      .map(x => {
        Try(DataType.fromJson(x)).toOption.flatMap {
          case s: StructType => Some(s)
          case _ => None
        }
      }
      )
      .collect.headOption.flatten

    val schema = loadedSchema match {
      case Some(x) => x
      case _ => {
        logError("fail to load schema, check the schemaPath")
        val fields = List(
          StructField("date", IntegerType, nullable = false)
        )

        StructType(fields)
      }
    }

    schema
  }

  def saveSchema(spark: SparkSession, path: String, schema: StructType, logPath: String): Boolean = {
    try {
      checkAndRemovePath(path, logPath)
      spark.sparkContext.parallelize(Seq(schema.json), 1).saveAsTextFile(path)
      writeLog("--> write schema to %s".format(path), logPath, true)
      true
    } catch {
      case e: Exception => {
        writeLog("--> Error to write schema" + e.toString, logPath, true)
        false
      }
    }
  }

  def isSame(left: Seq[Float], right: Seq[Float]): Boolean = {
    require(left.size == right.size, " they should be same length")
    var isSame = true;

    breakable(
      for ((leftValue, idx) <- left.zipWithIndex) {
        if (left(idx) != right(idx)) {
          isSame = false;
          break();
        }
      }
    )

    isSame
  }

  def equal(left: Array[Byte], right: Array[Byte]): Boolean = {
    if (left.length == right.length) {
      var isSame = true;
      breakable(
        for ((leftValue, idx) <- left.zipWithIndex) {
          if (left(idx) != right(idx)) {
            isSame = false;
            break();
          }
        }
      )

      isSame
    } else {
      println(left.length == right.length, " they should be same length")
      false
    }
  }

  def equal(left: Array[Short], right: Array[Short]): Boolean = {
    if (left.length == right.length) {
      var isSame = true;
      breakable(
        for ((leftValue, idx) <- left.zipWithIndex) {
          if (left(idx) != right(idx)) {
            isSame = false;
            break();
          }
        }
      )

      isSame
    } else {
      println(left.length == right.length, " they should be same length")
      false
    }
  }

  def euclideanDistance(xs: Seq[Float], ys: Seq[Float]): Float = {
    sqrt((xs zip ys).map { case (x, y) => pow(y - x, 2) }.sum).toFloat
  }

  def meanDouble(xs: List[Double]): Double = xs match {
    case Nil => 0.0
    case ys => ys.reduceLeft(_ + _) / ys.size.toDouble
  }

  def meanShort(xs: List[Int]): Double = xs match {
    case Nil => 0.0
    case ys => ys.reduceLeft(_ + _) / ys.size.toDouble
  }

  private[tscor] def cvtPId2Path(localPath: String, pId: Int): String = {
    require(pId >= 0 && pId < 100000, "pId: %d>= 0 && pId < 100000".format(pId))
    localPath + "/part-" + genZero(5 - pId.toString.length) + pId.toString
  }

  private[tscor] def genZero(nbr: Int): String = {
    require(nbr >= 0, s"nbr>=0, but input is $nbr")
    if (nbr == 0) "" else "0" + genZero(nbr - 1)
  }

  def normCvt(ts: Array[Double]): Array[Float] = {
    normalize(convert(ts))
  }

  def cvtVector2DataSeries(ds: Array[Double]): Array[Short] = {
    val tn = ds.map(x => x.toFloat)
    for (i <- 1 until tn.length) {
      tn(i) = tn(i - 1) + tn(i)
    }
    tn.map(_.toShort)
  }

  private def convert(ts: Array[Double]): Array[Float] = {
    val tn = ts.map(x => x.toFloat)
    for (i <- 1 until tn.length) {
      tn(i) = tn(i - 1) + tn(i)
    }
    tn
  }

  private def normalize(ts: Array[Float]): Array[Float] = {
    val count = ts.length
    val mean = ts.sum / count
    val variance = ts.map(x => math.pow(x - mean, 2)).sum / (count - 1)
    val std = math.sqrt(variance)
    ts.map(x => ((x - mean) / std).toFloat)
  }

  private[tscor] def checkStorageIntegrity(newPath: String, cfg: QryConfig): Boolean = {
    val paths = newPath :: List(cfg.localPath, cfg.meta2LocalIdPath, cfg.partNumPath, cfg.vioLocalPath, cfg.vioVbfPath, cfg.globalPath)

    var isExist = true
    breakable {
      for (path <- paths) {
        if (!Util.hdfsDirExists(path)) {
          writeLog("--> %s doesn't exist!".format(path), cfg.logPath, true)
          isExist = false
          break()
        }
      }
    }
    isExist
  }

  def getDirSizeM(path: String): Float = {
    if (Util.hdfsDirExists(path)) {
      val fs = FileSystem.get(new URI(path), new Configuration())
      val fsPath = new Path(path)
      val size = fs.getContentSummary(fsPath).getLength
      cvtByte2M(size)
    } else {
      0.0F
    }
  }

  def toProperUnit(size: Float): String = {
    if (size > 1024) {
      " %.2f G".format(size / 1024)
    } else {
      " %.2f M".format(size)
    }
  }


  def computeEuDistBatch(left: Array[Short], right: Array[(Array[Short], Long)]): Array[Long] = {
    val distLB = ArrayBuffer.empty[Long]

    for ((query, thres) <- right) {
      val dist = computeEuDistShort(left, query)

      val finalDist = if (dist <= thres) {
        dist
      } else {
        -1L
      }

      distLB += finalDist
    }

    distLB.toArray
  }

  def computeEuDistBatch(left: Array[Short], right: Array[Array[Short]]): Array[Long] = {
    val distLB = ArrayBuffer.empty[Long]

    for (query <- right) {
      val dist = computeEuDistShort(left, query)
      distLB += dist
    }

    distLB.toArray
  }

  def computeEuDistShort(left: Array[Short], right: Array[Short]): Long = {
    val value = (left zip right).map { case (x, y) => pow(y - x, 2) }.sum.toLong
    pow(value, 0.5).toLong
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

  def cvtArray2BitSet(value: Array[Byte], bitLen: Int): util.BitSet = {
    val bit = new util.BitSet(bitLen * value.length)

    val binaryStr = value.map(elem => {
      val elemValue = elem.toBinaryString
      if (elemValue.length == bitLen) {
        elemValue
      } else {
        genZero(bitLen - elemValue.length) + elemValue
      }
    }).mkString("")

    for (i <- 0 until bitLen * value.length) {
      if (binaryStr.charAt(i) == '1') {
        bit.set(i)
      }
    }

    bit
  }

  def cvtBitSet2Array(value: util.BitSet, bitLen: Int, sketchLen: Int): Array[Byte] = {
    val binArray = Array.fill(bitLen * sketchLen) {
      '0'
    }

    for (i <- 0 until bitLen * sketchLen) {
      if (value.get(i)) {
        binArray(i) = '1'
      }
    }

    binArray.mkString("")
      .sliding(bitLen, bitLen)
      .toArray
      .map(elem => Integer.parseInt(elem, 2).toByte)
  }
}