package org.apache.spark.edu.wpi.dsrg.tscor

import org.scalatest.FunSuite

import scala.util.Random
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

class Udf$Test extends FunSuite {

  test("breeze") {
  }

  test("test") {
    val p = Array(1, 2, 3, 4, 5, 6, 7, 8, 9)
    val idxs = List(0, 2)
  }

  test("nextdouble") {
    val generator = new Random(1)

    for (i <- 0 to 10) {
      println(Random.nextDouble())
    }
  }

  test("mod") {
    println(-1 % 50)
    println((-1 + 50) % 50)
    println(0 % 50)
  }

  test("getpath"){
    val path = "hdfs://localhost:9000/randwalk/syn-20-256-0.3-0.6"
    val paths = Util.getFileNextLevelDir(path)
    paths.foreach(x => println(x))
  }

  test("print"){
    println("%s %%".format("liang"))
  }

}
