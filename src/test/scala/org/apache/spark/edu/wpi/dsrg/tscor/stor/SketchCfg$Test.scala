package org.apache.spark.edu.wpi.dsrg.tscor.stor

import org.scalatest.FunSuite

class SketchCfg$Test extends FunSuite {

  test("testBitLen") {
    val p = List(3,4,6,64,32)
    for (elem <- p) {
      println(elem, cvt(elem))
    }
  }

  def cvt(cardinality:Int): Int ={
    math.ceil(math.log(cardinality)/math.log(2)).toInt
  }
}
