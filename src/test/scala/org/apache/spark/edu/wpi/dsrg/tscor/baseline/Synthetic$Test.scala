package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import org.apache.spark.SparkConf
import org.apache.spark.edu.wpi.dsrg.tscor.config._
import org.apache.spark.edu.wpi.dsrg.tscor.corr._
import org.apache.spark.edu.wpi.dsrg.tscor.stor._
import org.apache.spark.edu.wpi.dsrg.tscor.util.{DataLoader, QryData, Util}
import org.apache.spark.mllib.random.RandomRDDs
import org.apache.spark.sql.{Row, SparkSession}
import org.scalatest.FunSuite

import scala.util.Random

class Synthetic$Test extends FunSuite {

  test("test add noise") {
    val valuePercentage = 1.0F
    val valueNoiseStrength = 0.3F

    val patterns = RandomRDDs
      .normalVectorRDD(getSpark.sparkContext, 1, 256, 1, 123)
      .map(x => Util.normCvt(x.toArray))
      .collect

    val ts = patterns.map(pat => pat.map(value => addNoise(value, valuePercentage, valueNoiseStrength)))
    val pts =

    //    println(patterns(0).mkString(","))
      println(ts(0).mkString(","))
  }

  def addNoise(value: Float, valuePercentage: Float, valueNoiseStrength: Float): Float = {
    val percentage = if (Random.nextFloat() > valuePercentage) 0 else 1
    val newValue = value + (Random.nextGaussian() * valueNoiseStrength).toFloat * percentage

    if (value * newValue > 0) {
      newValue
    } else {
      value
    }
  }

  def progressiveAdd(ts: Array[Double]): Array[Float] = {
    val tn = ts.map(x => x.toFloat)
    for (i <- 1 until tn.length) {
      tn(i) = tn(i - 1) + tn(i)
    }
    tn
  }

  test("rdd") {
    val spark = getSpark
    Synthetic(spark, "rdd")
  }

  test("schema") {
    val spark = getSpark
    Synthetic(spark, "schema")
  }

  test("ts") {
    val spark = getSpark
    Synthetic(spark, "ts")
  }

  test("read") {
    val spark = getSpark
    val path = "hdfs://localhost:9000/randwalk/syn-10-256-0.2/meta=5BiljReA2D"
    val size = spark.sparkContext.objectFile[Row](path).count()
    println(size)
  }

  test("model") {
    val cfg = SynConfig.getClass(true)
    val syn = new Synthetic(getSpark, cfg)
    syn.model(1, 200)
  }

  //  test("model") {
  //    val patternNum = 1000
  //    val Pid = 0
  //    val recordNum = 130944
  //
  //    for (dev <- 1 to 100) {
  //      val standDev = (dev / 10.0).toFloat
  //
  //      val generator = new Random(1)
  //      val col = ListBuffer.empty[Int]
  //
  //      for (i <- 0 until recordNum) {
  //        val gausValue = generator.nextGaussian()
  //        val patternId = getPatternId(Pid, gausValue, standDev, patternNum);
  //        val result = patternId % patternNum
  //        //      println("%3d, gausValue: %2.4f".format(result, gausValue))
  //        col += result
  //      }
  //
  //      val spark = getSpark
  //      val patternPercent = spark.sparkContext
  //        .parallelize(col.toList)
  //        .map(x => (x, 1))
  //        .reduceByKey((a, b) => (a + b))
  //        .map { case (k, v) => (v.toFloat / recordNum, k) }
  //        .sortByKey(ascending = false)
  //        .collect()
  //
  //      //      patternPercent.foreach { case (v, k) => println("PId: %3d, percentage: %.5f ".format(k, v)) }
  //
  //      val patternPercentAll = patternPercent.map { case (k, v) => k / patternNum }
  //      val hmp = calEntropy(patternPercentAll) * patternNum
  //      val hp = calEntropy(1.0F / patternNum) * patternNum
  //      val hm = calEntropy(1.0F / patternNum) * patternNum
  //
  //      val afi_1 = 1 - (hmp - hp) / hm
  //      println("standDev %.3f, afi: %.3f, patternSize: %.3f"
  //        .format(standDev, afi_1, patternPercent.length.toFloat / patternNum))
  //    }
  //  }
  //
  //  def getPatternId(pid: Int, gausValue: Double, standDev: Float, patternNum: Int): Int = {
  //    val patternId = (pid + standDev * gausValue).toInt
  //
  //    if (patternId >= 0) {
  //      patternId % patternNum
  //    } else {
  //      (patternId + patternNum) % patternNum
  //    }
  //  }
  //
  //  def calEntropy(data: Array[Float]): Float = {
  //    val entropy = data.map(p => -p * log10(p) / log10(2)).sum
  //    entropy.toFloat
  //  }
  //
  //  def calEntropy(percent: Float): Float = {
  //    (-percent * log10(percent) / log10(2)).toFloat
  //  }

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
