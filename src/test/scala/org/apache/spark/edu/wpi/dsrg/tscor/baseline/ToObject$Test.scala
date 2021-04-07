package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import org.apache.spark.edu.wpi.dsrg.tscor.config.TrafficConfig
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

class ToObject$Test extends FunSuite {
  test("rest") {
    ToObject(getSpark, "other")
  }

  test("read") {
    val p = getSpark.sparkContext.objectFile[(Long, Array[Array[Short]])]("/home/lzhang6/DB/traffic/test/newData/2139/part-00004").map(_._1).collect()
    for (elem <- p) {
      println(elem)
    }
  }

  def getSpark: SparkSession = {
    val spark = SparkSession
      .builder()
      .appName("example")
      .master("local[*]")
      .getOrCreate()
    spark
  }

  test("test reading") {
    val p = getSpark.sparkContext
      .wholeTextFiles("/home/lzhang6/DB/ee/test/raw/Vaduz")
      .map { case (itemPath, item) => {
        val temp = item.split("\n").map(line => line.split(",").map(_.toShort));
        (temp.length, temp(0).length)
      }
      }.collect()

    for (elem <- p) {
      println(elem)
    }
  }

  test("us gpp") {
    ToObject(getSpark, "ee")
  }

  test("DEBUG_us_gpp") {
    val cfg = TrafficConfig.getClass(isPrint = false)
    val run = new ToObject(getSpark, cfg)

    //    run.DEBUG_us_gpp()
  }
}
