package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import org.apache.spark.SparkConf
import org.apache.spark.edu.wpi.dsrg.tscor.config._
import org.apache.spark.edu.wpi.dsrg.tscor.corr._
import org.apache.spark.edu.wpi.dsrg.tscor.stor._
import org.apache.spark.edu.wpi.dsrg.tscor.util
import org.apache.spark.edu.wpi.dsrg.tscor.util.{DataLoader, QryData}
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

import scala.collection.immutable.HashSet

class NoaaProcess$Test extends FunSuite {
  test("execute") {
    val spark = getSpark
    val cfg = NoaaConfig.getClass(true)
    val noaa = new NoaaProcess(spark, cfg)
    noaa.toOneRdd()
  }

  test("execute-achema") {
    val spark = getSpark
    val cfg = NoaaConfig.getClass(true)
    val noaa = new NoaaProcess(spark, cfg)
    noaa.addSchema()
  }

  test("retrieve time series") {
    val spark = getSpark
    val cfg = NoaaConfig.getClass(true)
    val noaa = new NoaaProcess(spark, cfg)
    noaa.retrieveTs()
  }

  test("all") {
    val spark = getSpark
    val cfg = NoaaConfig.getClass(true)
    val noaa = new NoaaProcess(spark, cfg)
    noaa.toOneRdd()
    noaa.addSchema()
    noaa.retrieveTs()
  }



  test("script for 1 T dataset") {
    val halfPath = "/home/lzhang6/Desktop/result/files/half.txt"
    val allPath = "/home/lzhang6/Desktop/result/files/all.txt"
    val savePath = "/home/lzhang6/Desktop/result/files/move1TData.txt"

    val spark = getSpark
    val halfCol = spark.sparkContext.textFile(halfPath).collect()

    val halfHs = HashSet(halfCol: _*)

    spark.sparkContext
      .textFile(allPath)
      .filter(x => !halfHs.contains(x))
      .map(x => "/home/lzhang6/hadoop/bin/hdfs dfs -cp /user/lzhang6/noaa/all/input-one/cityFips=" + x + " /user/lzhang6/noaa/one/input-one")
      .coalesce(1)
      .saveAsTextFile(savePath)
  }

  test("choose files") {
    def cvt(str: Array[String]): (Float, String) = {

      val size = if (str(1) == "M") {
        str(0).toFloat / 1024
      } else {
        str(0).toFloat
      }

      (size, str(2))
    }

    val path = "/home/lzhang6/Desktop/result/0915/all.txt"

    val size = 1.25F
    val savepath = "/home/lzhang6/Desktop/result/0915/noaa150.txt"

    val p = getSpark.sparkContext
      .textFile(path)
      .map(file => {
        val str = file.split(" ")
        cvt(str)
      }).cache()

    println(p.map(_._1).sum())
    p.map(_._2).coalesce(1).saveAsTextFile(savepath)
  }

  test("test case") {
    val path = "/home/lzhang6/Desktop/result/0915/"
    val names = List("noaa150.txt", "noaa125.txt", "noaa100.txt", "noaa075.txt", "noaa050.txt")

    for (name <- names) {
      val num = getSpark.sparkContext
        .textFile(path + name).count()

      println("==> %s: %d".format(name, num))
    }
  }

  def getSpark: SparkSession = {
    val conf = new SparkConf().setAppName("test-storage")
    conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    conf.set("spark.sql.parquet.compression.codec", "uncompressed")
    conf.registerKryoClasses(Array(
      classOf[AssConfig],
      classOf[ClConfig],
      classOf[LogConfig],
      classOf[QryConfig],
      classOf[StoConfig],
      classOf[SynConfig],
      classOf[CorEvaMetric],
      classOf[HPattern],
      classOf[HRepresentation],
      classOf[LPattern],
      classOf[Pattern],
      classOf[Representation],
      classOf[Global],
      classOf[Local],
      classOf[LocalPartitioner],
      classOf[LocalVioPartitioner],
      classOf[QryData],
      classOf[DataLoader]))

    val spark = SparkSession
      .builder()
      .config(conf)
      .master("local[*]")
      .getOrCreate()

    spark
  }
}
