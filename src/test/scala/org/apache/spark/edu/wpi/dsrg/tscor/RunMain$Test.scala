package org.apache.spark.edu.wpi.dsrg.tscor

import org.apache.spark.SparkConf
import org.apache.spark.edu.wpi.dsrg.tscor.baseline.{CreateLabel, ToObject}
import org.apache.spark.edu.wpi.dsrg.tscor.config._
import org.apache.spark.edu.wpi.dsrg.tscor.corr._
import org.apache.spark.edu.wpi.dsrg.tscor.stor.{Global, Local, LocalPartitioner, LocalVioPartitioner}
import org.apache.spark.edu.wpi.dsrg.tscor.util.{DataLoader, QryData}
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

class RunMain$Test extends FunSuite {

  test("assessment") {
    Assessment(getSpark)
  }

  test("storage") {
    Storage2(getSpark, 90, 0.13F)
  }

  test("storage-syn") {
    Storage2(getSpark, 82, 0.92F)
  }

  test("storage-syn-2") {
    Storage2(getSpark, 90, 0.92F)
  }

  test("storage-syn-3") {
    Storage2(getSpark, 69, 0.11F)
  }

  test("query") {
    Query(getSpark)
  }

  test("label") {
    CreateLabel(getSpark)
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
