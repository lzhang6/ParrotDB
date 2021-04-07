package org.apache.spark.edu.wpi.dsrg.tscor.util

import org.scalatest.FunSuite

class GroupOps$Test2 extends FunSuite {
  //  val spark = SparkSession
  //    .builder()
  //    .appName("example")
  //    .master("local[*]")
  //    .getOrCreate()

  test("NaN") {
    val p = Seq(Float.NaN, Float.NaN)
    println(p.mkString("-"))
  }

  test("calEntropy") {
    val data = Array(0.1F, 0.2F, 0.3F, 0.2F, 0.2F)
    val result = GroupOps.calEntropy(data)

    println(result)
  }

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
  //    val repsRdd = dataRdd
  //      .map[(String, BitSet)](x => (x._1, BaseOps.cvt2Base(x._2)))
  //      .groupByKey()
  //      .mapValues { iterBases => {
  //        CvtBases2Represent.withoutRid(iterBases)
  //      }
  //      }
  //
  //    for (radius <- 1 to 30) {
  ////      println("New Radius : " + radius + " *" * 35)
  //      val ballRdd = repsRdd.mapValues(x => GroupOps.ballPartitionWithoutRid(x, radius))
  //        .persist(StorageLevel.MEMORY_AND_DISK)
  //
  //      for (epsilon <- List(0.03F)) {
  //        val splitRdd = ballRdd
  //          .mapValues(x => GroupOps.splitPatVioWithoutRid(x._1, 0.03F, x._2, x._3))
  //          .persist(StorageLevel.MEMORY_ONLY)
  //
  //        val patAry = splitRdd
  //          .flatMap(_._2._2)
  //          .reduceByKey((x, y) => x + y).map(_._2)
  //          .collect()
  //
  //        val subPatColVio = splitRdd
  //          .map(x => (x._2._1, x._2._2.map(_._2), x._2._3))
  //          .collect()
  //
  //        splitRdd.unpersist()
  //        val metric = GroupOps.calMetrics(subPatColVio, patAry)
  //        println("Radius: %2d".format(radius) + " Epsilon: " + epsilon + " Metric: " + metric)
  //      }
  //      ballRdd.unpersist()
  //    }
  //  }
}
