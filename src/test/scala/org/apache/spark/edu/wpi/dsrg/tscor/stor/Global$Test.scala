package org.apache.spark.edu.wpi.dsrg.tscor.stor

import org.apache.spark.edu.wpi.dsrg.tscor.config.QryConfig
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

import scala.collection.immutable.HashMap

class Global$Test extends FunSuite {
  val spark = SparkSession
    .builder()
    .appName("example")
    .master("local[*]")
    .getOrCreate()

//  test("meta2LocalIdHm") {
//    val cfg = QryConfig.getClass(true)
//
//    val g = Global(spark)
//    g.loadGlobalFromHdfs(cfg)
//    g.meta2LocalIdHm.toList.foreach(x => println(x._1, x._2))
//
//  }

  test(""){

  }

  test("test"){
    val path = "hdfs://localhost:9000/noaa/small-50-day/saveRepart-50-output/meta2LocalId"

    val meta2Local = spark.sparkContext.objectFile[(String, Int)](path).collect()
    meta2Local.foreach(x => println(x._1, x._2))

    val hm: HashMap[String, Int] = HashMap(meta2Local: _*)
  }
}
