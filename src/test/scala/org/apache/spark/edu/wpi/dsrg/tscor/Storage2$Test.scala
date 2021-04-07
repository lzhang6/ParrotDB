package org.apache.spark.edu.wpi.dsrg.tscor

import org.apache.spark.SparkConf
import org.apache.spark.edu.wpi.dsrg.tscor.baseline.{CreateLabel, NoaaProcess}
import org.apache.spark.edu.wpi.dsrg.tscor.config.{StoConfig, _}
import org.apache.spark.edu.wpi.dsrg.tscor.corr._
import org.apache.spark.edu.wpi.dsrg.tscor.stor._
import org.apache.spark.edu.wpi.dsrg.tscor.util._
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

class Storage2$Test extends FunSuite {

  test("storage") {
    Storage2(getSpark, 73, 0.14F)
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