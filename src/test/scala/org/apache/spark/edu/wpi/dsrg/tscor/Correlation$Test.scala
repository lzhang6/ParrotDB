package org.apache.spark.edu.wpi.dsrg.tscor

import java.util.BitSet

//import org.apache.spark.edu.wpi.dsrg.tscor.config.CorConfig
import org.apache.spark.edu.wpi.dsrg.tscor.util.DataLoader
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

class Correlation$Test extends FunSuite {
//  val spark = SparkSession
//    .builder()
//    .appName("example")
//    .master("local[*]")
//    .getOrCreate()
//
//  test("appy"){
//    Correlation(spark)
//  }
//
//  test("test-string"){
//    val cfg = CorConfig.getClass(true)
//    val sampRdd = DataLoader(spark).readSamp(cfg)
//
//    val result = sampRdd.map[String](record => (record._1)).collect()
////    Base.cvt2Base(record._2)
////    result.foreach(r => println(r._1,r._2))
//    result.foreach(r => println(r))
//  }
//
//  test("test-bitset"){
//    val cfg = CorConfig.getClass(true)
//    val sampRdd = DataLoader(spark).readSamp(cfg)
//
//    val result = sampRdd.map[BitSet](record => (BaseOps.cvt2Base(record._2))).collect()
//    //    Base.cvt2Base(record._2)
//    //    result.foreach(r => println(r._1,r._2))
//    result.foreach(r => println(r))
//  }
//
//  test("test-arrayFloat"){
//    val cfg = CorConfig.getClass(true)
//    val sampRdd = DataLoader(spark).readSamp(cfg)
//    val cor = new Correlation(spark)
//
////    val result = sampRdd.map[Array[Float]](record => (record._2).mkString("-")).collect()
//    val result = sampRdd.map[String](record => (record._2).mkString("-")).collect()
//    //    Base.cvt2Base(record._2)
//    //    result.foreach(r => println(r._1,r._2))
//    result.foreach(r => println(r))
//  }
}
