package org.apache.spark.edu.wpi.dsrg.tscor.corr

import org.apache.spark.SparkConf
import org.apache.spark.edu.wpi.dsrg.tscor.config.{AssConfig, ClConfig, LogConfig, QryConfig, StoConfig, SynConfig}
import org.apache.spark.edu.wpi.dsrg.tscor.stor.{DimenCfg, Global, Local, LocalPartitioner, LocalVioPartitioner, SketchCfg}
import org.apache.spark.edu.wpi.dsrg.tscor.util.{DataLoader, QryData}
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

class Sketch$Test extends FunSuite {

  test("testCvt") {
    val path = "/Users/lzhang6/project/other/corDsProject/newData/2437"
    val dimCfg = DimenCfg(640, 380, 32, 38)
    val sketchCfg = SketchCfg(255, 0, 10,10)

//    val p = getSpark.sparkContext.textFile(path).map(x => Sketch.cvt(x,dimCfg,sketchCfg,"test")).collect()

    val p = getSpark.sparkContext
      .wholeTextFiles(path).map(x => (x._1.split("/").last, {
      val data =  x._2.split("\n").map(line => line.split(",").map(_.toShort))

      (data.length, data(0).length)
    })).collect()

    println("total %d".format(p.length))

    println(p.foreach(x => println(x._1, x._2)))
  }

  def getSpark: SparkSession = {
    val conf = new SparkConf().setAppName("test-storage")

    val spark = SparkSession
      .builder()
      .config(conf)
      .master("local[*]")
      .getOrCreate()

    spark
  }
}
