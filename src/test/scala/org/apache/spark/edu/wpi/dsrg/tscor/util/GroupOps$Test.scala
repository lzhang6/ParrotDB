package org.apache.spark.edu.wpi.dsrg.tscor.util

import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

class GroupOps$Test extends FunSuite {

  val spark = SparkSession
    .builder()
    .appName("example")
    .master("local[*]")
    .getOrCreate()

  //  test("Grouping-2-steps-single column elements") {
  //    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-5-timeSeries-4-64-0.1-100000-true-2-rid"
  //    val basePath = "hdfs://localhost:9000/user/syn/syn-meta-5-5-timeSeries-4-64-0.1-100000-true-2-rid"
  //
  //    val cols = (Array("meta", "timeSeries")).map(new Column(_))
  //    implicit val costEncoder1 = Encoders.kryo[(String, Seq[Float])]
  //
  //    val dataRdd = spark.read
  //      .format("parquet")
  //      .option("basePath", basePath)
  //      .load(path)
  //      .select(cols: _*)
  //      .map(row => {
  //        (row.getString(0), row.getSeq[Float](1))
  //      }).rdd
  //
  //    val repsRdd = dataRdd.map[(String, BitSet)](x => (x._1, BaseOps.cvt2Base(x._2)))
  //      .groupByKey()
  //      .mapValues { iterBases => {
  //        CvtBases2Represent.withoutRid(iterBases)
  //      }
  //      }
  //
  //    for (radius <- List(1, 2, 3, 4, 5, 6, 7, 8, 9)) {
  //      println("New Radius : " + radius + " *" * 35)
  //      val ballRdd = repsRdd.mapValues(x => GroupOps.ballPartitionWithoutRid(x, radius))
  //        .persist(StorageLevel.MEMORY_AND_DISK)
  //
  //      for (epsilon <- List(0.01F, 0.02F, 0.03F, 0.04F, 0.05F, 0.06F)) {
  //        val splitRdd = ballRdd
  //          .mapValues(x => GroupOps.splitPatVioWithoutRid(x._1, 0.03F, x._2, x._3))
  //          .persist(StorageLevel.MEMORY_ONLY)
  //
  //        val patAry = splitRdd
  //          .flatMap(_._2._2)
  //          .reduceByKey((x, y) => x + y).map(_._2)
  //          .collect()
  //
  //        val subtotalPatColVio = splitRdd
  //          .map(x => (x._2._1, x._2._2.map(_._2), x._2._3))
  //          .collect()
  //
  //        splitRdd.unpersist()
  //        val metric = GroupOps.calMetrics(subtotalPatColVio, patAry)
  //        println("Radius: " + radius + " Epsilon: " + epsilon + " Metric: " + metric)
  //      }
  //      ballRdd.unpersist()
  //    }
  //  }

  //  test("Partition-Split-multi column elements") {
  //    //    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.05-100000-true-2-rid/meta=3GqZv"
  //    //    val basePath = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.05-100000-true-2-rid"
  //
  //    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.08-100000-true-2-rid"
  //    val basePath = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.08-100000-true-2-rid"
  //
  //    val cols = (Array("meta", "timeSeries")).map(new Column(_))
  //    implicit val costEncoder1 = Encoders.kryo[(String, Seq[Float])]
  //
  //    val dataRdd = spark.read
  //      .format("parquet")
  //      .option("basePath", basePath)
  //      .load(path)
  //      .select(cols: _*)
  //      .map(row => {
  //        (row.getString(0), row.getSeq[Float](1))
  //      }).rdd
  //
  //    val repsRdd = dataRdd.map[(String, BitSet)](x => (x._1, BaseOps.cvt2Base(x._2)))
  //      .groupByKey()
  //      .mapValues { iterBases => {
  //        CvtBases2Represent.withoutRid(iterBases)
  //      }
  //      }
  //
  //    for (radius <- List(3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)) {
  //      val result1 = repsRdd
  //        .mapValues(x => GroupOps.ballPartitionWithoutRid(x, radius))
  //        .mapValues(x => GroupOps.splitPatVioWithoutRid(x._1, 0.03F, x._2, x._3))
  //        .collect()
  //
  //      println("Ball Partition : " + radius + " * " * 20)
  //      result1.foreach(x => println(
  //        x._1 + " : %10d".format(x._2._1) + " vio  %10d".format(x._2._3) + " percent: %.4f".format(x._2._3.toFloat / x._2._1)
  //          + " pattern: " + x._2._2.map(x => x._2.toString).mkString("; ")
  //      ))
  //    }
  //  }
  //
  //  test("ball partition-multi column elements") {
  //    //    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.05-100000-true-2-rid/meta=3GqZv"
  //    //    val basePath = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.05-100000-true-2-rid"
  //
  //    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.08-100000-true-2-rid"
  //    val basePath = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.08-100000-true-2-rid"
  //
  //    val cols = (Array("meta", "timeSeries")).map(new Column(_))
  //    implicit val costEncoder1 = Encoders.kryo[(String, Seq[Float])]
  //
  //    val dataRdd = spark.read
  //      .format("parquet")
  //      .option("basePath", basePath)
  //      .load(path)
  //      .select(cols: _*)
  //      .map(row => {
  //        (row.getString(0), row.getSeq[Float](1))
  //      }).rdd
  //
  //    val repsRdd = dataRdd.map[(String, BitSet)](x => (x._1, BaseOps.cvt2Base(x._2)))
  //      .groupByKey()
  //      .mapValues { iterBases => {
  //        CvtBases2Represent.withoutRid(iterBases)
  //      }
  //      }
  //
  //    //    val result0 = repsRdd.collect()
  //    //    println("Representation" + "-* " * 15)
  //    //    result0.foreach(x => println(x._1 + " : \n" + x._2.mkString("\n")))
  //    //    result0.foreach(x => println(x._1 + " : \n" + x._2.map(_.freq).mkString("-")))
  //
  //    for (radius <- List(3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)) {
  //      val result1 = repsRdd.mapValues(x => GroupOps.ballPartitionWithoutRid(x, radius)).collect()
  //      println("Ball Partition : " + radius + " * " * 70)
  //      result1.foreach(x => println(x._1 + " : " + x._2._1
  //        + "\n Uncluster Rep nbr: " + x._2._2.size + " totalFreq: " + x._2._2.map(_.freq).sum + " List: " + x._2._2.map(_.freq).mkString("-")
  //        + "\n" + " - " * 65 + "\n"
  //        + x._2._3.mkString("\n")))
  //    }
  //  }
  //
  //  test("ball partition") {
  //    //    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.05-100000-true-2-rid/meta=3GqZv"
  //    //    val basePath = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.05-100000-true-2-rid"
  //
  //    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.08-100000-true-2-rid/meta=40ScD"
  //    val basePath = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.08-100000-true-2-rid"
  //
  //    val cols = (Array("meta", "timeSeries")).map(new Column(_))
  //    implicit val costEncoder1 = Encoders.kryo[(String, Seq[Float])]
  //
  //    val dataRdd = spark.read
  //      .format("parquet")
  //      .option("basePath", basePath)
  //      .load(path)
  //      .select(cols: _*)
  //      .map(row => {
  //        (row.getString(0), row.getSeq[Float](1))
  //      }).rdd
  //
  //    val repsRdd = dataRdd.map[(String, BitSet)](x => (x._1, BaseOps.cvt2Base(x._2)))
  //      .groupByKey()
  //      .mapValues { iterBases => {
  //        CvtBases2Represent.withoutRid(iterBases)
  //      }
  //      }
  //
  //    val result0 = repsRdd.collect()
  //    println("Representation" + "-* " * 15)
  //    result0.foreach(x => println(x._1 + " : \n" + x._2.mkString("\n")))
  //
  //    println("Ball Partition" + "-* " * 15)
  //    val result1 = repsRdd.mapValues(x => GroupOps.ballPartitionWithoutRid(x, 3)).collect()
  //    result1.foreach(x => println(x._1 + " : " + x._2._1
  //      + "\n" + x._2._2.mkString("\n")
  //      + "\n" + " *" * 10 + "\n"
  //      + x._2._3.mkString("\n")))
  //
  //
  //    println("Ball Partition" + "-* " * 15)
  //    val result2 = repsRdd.mapValues(x => GroupOps.ballPartitionWithoutRid(x, 4)).collect()
  //    result2.foreach(x => println(x._1 + " : " + x._2._1
  //      + "\n" + x._2._2.mkString("\n")
  //      + "\n" + " *" * 10 + "\n"
  //      + x._2._3.mkString("\n")))
  //
  //
  //    println("Ball Partition" + "-* " * 15)
  //    val result3 = repsRdd.mapValues(x => GroupOps.ballPartitionWithoutRid(x, 5)).collect()
  //    result3.foreach(x => println(x._1 + " : " + x._2._1
  //      + "\n" + x._2._2.mkString("\n")
  //      + "\n" + " *" * 10 + "\n"
  //      + x._2._3.mkString("\n")))
  //
  //
  //    println("Ball Partition" + "-* " * 15)
  //    val result4 = repsRdd.mapValues(x => GroupOps.ballPartitionWithoutRid(x, 6)).collect()
  //    result4.foreach(x => println(x._1 + " : " + x._2._1
  //      + "\n" + x._2._2.mkString("\n")
  //      + "\n" + " *" * 10 + "\n"
  //      + x._2._3.mkString("\n")))
  //  }
  //
  //  test("testing-sorted") {
  //    //    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-32-0.1-1000000-true-2-rid/meta=49eJL"
  //    //    val basePath = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-32-0.1-1000000-true-2-rid"
  //
  //    val path = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.05-100000-true-2-rid/meta=3GqZv"
  //    val basePath = "hdfs://localhost:9000/user/syn/syn-meta-5-10-timeSeries-4-64-0.05-100000-true-2-rid"
  //
  //    val cols = (Array("meta", "timeSeries")).map(new Column(_))
  //    implicit val costEncoder1 = Encoders.kryo[(String, Seq[Float])]
  //
  //    val dataRdd = spark.read
  //      .format("parquet")
  //      .option("basePath", basePath)
  //      .load(path)
  //      .select(cols: _*)
  //      .map(row => {
  //        (row.getString(0), row.getSeq[Float](1))
  //      }).rdd
  //
  //    val repsRdd = dataRdd.map[(String, BitSet)](x => (x._1, BaseOps.cvt2Base(x._2)))
  //      .groupByKey()
  //      .mapValues { iterBases => {
  //        val db = CvtBases2Represent.withoutRid(iterBases)
  //        db.sortWith(_.freq > _.freq)
  //      }
  //      }.persist(StorageLevel.MEMORY_AND_DISK)
  //
  //    val result1 = repsRdd.collect()
  //    println("Representation" + "-* " * 15)
  //    result1.foreach(x => println(x._1 + " : \n" + x._2.mkString("\n")))
  //
  //    println("Ball Partition" + "-* " * 15)
  //    val result2 = repsRdd.mapValues(x => GroupOps.ballPartitionWithoutRid(x, 4)).collect()
  //    result2.foreach(x => println(x._1 + " : " + x._2._1 + "\n" + x._2._2.mkString("\n") + " *" * 10 + "\n" + x._2._3.mkString("\n")))
  //  }
  //
  //  test("list buffer") {
  //    val sAry = Array("a", "b", "c", "d", "e", "f", "g")
  //    val lb = new ListBuffer[String]()
  //
  //    lb ++= sAry
  //
  //    println(lb.mkString(" - "), lb.length)
  //    for ((x, i) <- lb.zipWithIndex) {
  //      print(i, "-", x)
  //    }
  //
  //
  //    lb.remove(1)
  //
  //    println(lb.mkString(" - "), lb.length)
  //    for ((x, i) <- lb.zipWithIndex) {
  //      print(i, "-", x)
  //    }
  //
  //
  //    lb.remove(1)
  //    println(lb.mkString(" - "), lb.length)
  //    for ((x, i) <- lb.zipWithIndex) {
  //      print(i, "-", x)
  //    }
  //
  //
  //    lb.remove(3)
  //    println(lb.mkString(" - "), lb.length)
  //    for ((x, i) <- lb.zipWithIndex) {
  //      print(i, "-", x)
  //    }
  //
  //  }
  //
  //  test("Array buffer") {
  //    val patAry = new ArrayBuffer[String]();
  //
  //    //    patAry += "a"
  //
  //    for (c <- patAry) {
  //      println(c)
  //    }
  //  }
  //
  //  test("grouping") {
  //    val sAry = Array("a", "b", "c", "d", "e", "f", "g")
  //    val lb = new ListBuffer[String]()
  //    lb ++= sAry
  //
  //    for ((c1, i1) <- lb.zipWithIndex) {
  //
  //      for ((c2, i2) <- lb.zipWithIndex) {
  //        if (c2 == "b" || c2 == "e") {
  //          lb.remove(i2)
  //          println("remove", c2, i2)
  //        }
  //        println("process:", lb.mkString("-"), lb.length)
  //      }
  //
  //      println("final:", lb.mkString("-"), lb.length, "\n\n")
  //
  //    }
  //  }
  //
  //  test("one loop") {
  //    val sAry = Array("a", "b", "a", "d", "a", "f", "g")
  //    val lb = new ListBuffer[String]()
  //    lb ++= sAry
  //
  //    for ((c1, i1) <- lb.zipWithIndex) {
  //      println("loop")
  //      if (c1 == "a") {
  //        lb.remove(i1)
  //
  //        println("remove ", i1)
  //      }
  //    }
  //
  //    println(lb.mkString("-"), lb.length)
  //  }
  //
  //  test(" while loop") {
  //    val sAry = Array("a", "b", "a", "d", "a", "f", "g")
  //    val lb = new ListBuffer[String]()
  //    lb ++= sAry
  //
  //    while (!lb.isEmpty) {
  //      println(lb.mkString(" - "))
  //    }
  //  }
  //
  //  test("reverse") {
  //
  //    for (i <- (0 until 2).reverse) {
  //      println(i)
  //    }
  //  }
  //
  //  test("Listbuffer") {
  //    val items = ListBuffer.empty[String]
  //    items ++= List("A", "B", "C", "D", "E")
  //    println(items(0), items.length, items)
  //
  //    items.remove(0)
  //    println(items(0), items.length, items)
  //
  //    items.remove(0)
  //    println(items(0), items.length, items)
  //
  //    items.remove(0)
  //    println(items(0), items.length, items)
  //  }
  //
  //  test("items.isEmpty") {
  //    val items = ListBuffer.empty[String]
  //    items ++= List("A", "B", "C", "D", "E")
  //
  //    do {
  //      println(items(0), items.length, items)
  //      items.remove(0)
  //    } while (!items.isEmpty)
  //  }
  //
  //  test("empty list") {
  //    val k = ListBuffer.empty[String];
  //    val kl = k.toList
  //
  //    for (p <- kl) {
  //      println(p)
  //    }
  //  }
}
