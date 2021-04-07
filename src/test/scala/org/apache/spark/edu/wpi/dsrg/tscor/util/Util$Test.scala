package org.apache.spark.edu.wpi.dsrg.tscor.util

import java.util.BitSet

import org.apache.spark.edu.wpi.dsrg.tscor.config.LogConfig
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.scalatest.FunSuite
import java.util

class Util$Test extends FunSuite {


  test("calHamDist") {
    val left = new BitSet(10)
    left.set(1)
    left.set(5)

    val right = new BitSet(10)
    right.set(5)
    right.set(7)
    right.set(8)
  }

  test("floatToList") {
    val result = Util.floatScopeToList(0.01F, 0.04F)
    println(result.mkString("-"))
  }

  test("isSame") {
    val left = Seq(1.0F, 2F, 3F)
    val right = Seq(1.0F, 2.1F, 3.0F)

    val result = Util.isSame(left, right)
    println(result)
  }

  test("saveSchema") {
    val spark = SparkSession
      .builder()
      .appName("example")
      .master("local[*]")
      .getOrCreate()
    val fields = List(
      StructField("metaValue", StringType, nullable = false),
      StructField("rid", IntegerType, nullable = false),
      StructField("timeSeries", ArrayType(FloatType, false), nullable = false),
      StructField("other", StringType, nullable = true))
    val schema = StructType(fields)

    val path = "hdfs://localhost:9000/user/schema"
    val cfg = new LogConfig()
    Util.saveSchema(spark, path, schema, cfg.logPath)
  }

  test("bitset") {
    val a = new BitSet(3)

    println(a.size)
    println(a.length())
    a.set(32)
    println(a.toByteArray.size)
  }

  test("byte size") {
    val a = 5.toByte
    val as = a.toBinaryString
    println(as)
    println(as.length)
  }

  test("bitset-2"){
    val bit = new util.BitSet(10)
    bit.set(10)
    val result = bit.toByteArray.mkString("-")
    println(result)
    println(bit.get(10))
    println(bit.get(9))
  }

  test("cvtBitSet2Array"){
    val bingStr = Array.fill(9) {
      '0'
    }

//    println(bingStr.mkString(""))

    bingStr(2) = '1'
    bingStr(6) = '1'
//    println(bingStr.mkString(""))

    val binArray = bingStr.mkString("").sliding(3,3).toArray
//    println(binArray.mkString("-"))

    for (e <- binArray){
      println(e, Integer.parseInt(e, 2))
    }


    val s = binArray.map(e => Integer.parseInt(e, 2).toByte).mkString(" - ")
    println(s)
  }

  test("Integer.parseInt"){
    val v = Integer.parseInt("0101",2).toByte
    println(v)
  }

  test("cvtBitSet2Array-3"){
    val value = new util.BitSet()
    value.set(2)
    value.set(6)

    val ary = Util.cvtBitSet2Array(value, 3,3)
    println(ary.mkString("-"))
  }
}