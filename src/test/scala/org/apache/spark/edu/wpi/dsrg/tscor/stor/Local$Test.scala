package org.apache.spark.edu.wpi.dsrg.tscor.stor


import java.util.BitSet

import org.apache.spark.edu.wpi.dsrg.tscor.corr.{Pattern, Representation}
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

import scala.collection.immutable.HashMap

class Local$Test extends FunSuite {

  val spark = SparkSession
    .builder()
    .appName("example")
    .master("local[*]")
    .getOrCreate()

//  test("query-false") {
//    val path = "hdfs://localhost:9000/user/syn-meta-5-5-timeSeries-4-128-0.1-5000000-true-50-rid-output/local/part-00001"
//
//    val queryBase = new BitSet()
//    queryBase.set(4)
//
//    val patternBase = new BitSet()
//    patternBase.set(6)
//    val rep = new Representation(patternBase, 6)
//    val pat = new Pattern(rep, 6)
//
//    val result = spark.sparkContext
//      .objectFile[(String, Local)](path)
//      .map { case (localName, localStruct) => localStruct.exactMatchQuery(queryBase, pat) }
//      .collect()
//
//    result.foreach(x => println(x.mkString("-")))
//  }

//  test("query-true") {
//    val path = "hdfs://localhost:9000/user/syn-meta-5-5-timeSeries-4-128-0.1-5000000-true-50-rid-output/local/part-00004"
//
//    val hpat = spark.sparkContext
//      .objectFile[(String, Local)](path)
//      .map { case (localName, localStruct) => localStruct.getOneHPatternForTest() }
//      .collect()(0)
//
//    val pat = hpat.getPattern()
//    val queryBase = pat.base
//
//
//    val result = spark.sparkContext
//      .objectFile[(String, Local)](path)
//      .map { case (localName, localStruct) => localStruct.exactMatchQuery(queryBase, pat) }
//      .collect()
//
//    result.foreach(x => println(x.mkString("-")))
//  }

  test("list contain"){
    val k = List("abc", "dbc","cde")
    val f = k.filter(_.contains("a"))
    print(f.mkString(" - "))
  }

  test("read meta2Locals"){
    val path = "hdfs://localhost:9000/user/syn-meta-5-5-timeSeries-4-128-0.1-5000000-true-50-rid-output/meta2LocalId"
    val meta2Local = spark.sparkContext.objectFile[(String, String)](path).collect()
    val hm: HashMap[String, String] = HashMap(meta2Local: _*)

    meta2Local.foreach(x => println(x._1, x._2))
  }
}
