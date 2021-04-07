package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import org.scalatest.FunSuite

class GppConvert$Test extends FunSuite {


//  test("testCvt") {
//    val records = Array(Array(0, 0, 3, 3).map(_.toShort),
//      Array(1, 0, 0, 3).map(_.toShort),
//      Array(1, 3, 1, 0).map(_.toShort))
//
//    val (mean, std) = GppConvert.get_mean_variance(records)
//    val record = GppConvert.stretch_metric(records, mean, std)
//
//    println("mean \t", mean)
//    println("std \t", std)
//
//    for (elem <- record) {
//      println(elem.mkString(","))
//    }
//  }


  test("cvt_float_short") {
    val bound = 6.0F

    val vl = List(1.0F, 2.0F, -16.0F, 7.0F, 0.0F)
    for (v <- vl) {
      val result = GppConvert.cvt_float_short(v, bound)
      println(v, result)
    }
  }
}

