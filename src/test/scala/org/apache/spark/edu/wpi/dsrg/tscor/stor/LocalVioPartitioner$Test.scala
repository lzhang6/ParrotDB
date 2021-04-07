package org.apache.spark.edu.wpi.dsrg.tscor.stor

import org.scalatest.FunSuite

class LocalVioPartitioner$Test extends FunSuite {

  test("cvt"){
    val idx = 1
    val name = "vioPat"+idx.toString

    println(name.toString.drop(6).toInt)
  }
}
