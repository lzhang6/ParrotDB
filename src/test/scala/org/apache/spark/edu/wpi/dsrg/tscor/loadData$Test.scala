package org.apache.spark.edu.wpi.dsrg.tscor

import java.net.URI

import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{BlockLocation, FileStatus, FileSystem, LocatedFileStatus, Path}
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

import scala.collection.mutable.ListBuffer

class loadData$Test extends FunSuite {

  def getSpark: SparkSession ={
    val spark = SparkSession
      .builder()
      .appName("example")
      .master("local[*]")
      .getOrCreate()
    spark
  }


  test("read block"){
    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-1-timeSeries-4-128-0.1-500000-true-50-rid/meta=LQg5C/part-00003-f834fd4f-ceed-4dae-a6ab-9ba700cdb39e.c000.snappy.parquet"
//    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-1-timeSeries-4-128-0.1-500000-true-50-rid/meta=LQg5C"
    val p = new Path(new URI(path))
    val fs = FileSystem.get(new URI(path), new Configuration())

    val f = fs.getFileStatus(p)
    val len = f.getLen
    val blockSize = f.getBlockSize
    val numBlocks = (len + blockSize - 1) / blockSize
    val locs = fs.getFileBlockLocations(p, 0, len)

    println(len)
    println(blockSize)
    println(numBlocks)
    println(locs.size)
    locs.foreach(x => println(x))
  }

  test("list file size"){
//    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-1-timeSeries-4-128-0.1-500000-true-50-rid/meta=LQg5C/part-00003-f834fd4f-ceed-4dae-a6ab-9ba700cdb39e.c000.snappy.parquet"
    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-1-timeSeries-4-128-0.1-500000-true-50-rid"
    val fs = FileSystem.get(new URI(path), new Configuration())
    val files = fs.listFiles(new Path(path), true)


    val lfs = ListBuffer.empty[LocatedFileStatus]

    while (files.hasNext) {
      val file = files.next()
      lfs += file
    }

    lfs.toList.foreach(x => println(x))
  }

  test("read block2 "){
    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-1-timeSeries-4-128-0.1-500000-true-50-rid/meta=LQg5C/part-00003-f834fd4f-ceed-4dae-a6ab-9ba700cdb39e.c000.snappy.parquet"
    //    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-1-timeSeries-4-128-0.1-500000-true-50-rid/meta=LQg5C"
    val p = new Path(new URI(path))
    val fs = FileSystem.get(new URI(path), new Configuration())

//    val f = fs.getFileStatus(p)
//    val len = f.getLen
//    val blockSize = f.getBlockSize
//    val numBlocks = (len + blockSize - 1) / blockSize
    val locs = fs.getFileBlockLocations(p, 0, 3)

//    println(len)
//    println(blockSize)
//    println(numBlocks)
    println(locs.size)
    locs.foreach(x => println(x))
  }

  test("txt"){
    val path = "/home/lzhang6/DB/traffic/t.txt"

    getSpark.sparkContext.textFile(path)
      .map(line => line.split("/"))
      .filter(_.length == 3)
      .map(x => (x(1),1))
      .reduceByKey((a,b)=>a+b)
      .map{case (x,y)=>x+"/"+y}
      .coalesce(1)
      .saveAsTextFile("./etc/s1")

//    data.foreach(x => println(x))
  }

  test("math"){
    val size = "1001"
    val aveSize = 100
    val result = math.ceil(size.toDouble/aveSize)
    println(result)
  }
}
