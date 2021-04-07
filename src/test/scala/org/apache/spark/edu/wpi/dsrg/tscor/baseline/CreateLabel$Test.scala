package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import org.apache.spark.SparkConf
import org.apache.spark.edu.wpi.dsrg.tscor.config._
import org.apache.spark.edu.wpi.dsrg.tscor.corr._
import org.apache.spark.edu.wpi.dsrg.tscor.stor._
import org.apache.spark.edu.wpi.dsrg.tscor.util.{DataLoader, QryData}
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

import scala.collection.mutable.ArrayBuffer
import scala.util.Sorting.quickSort

class CreateLabel$Test extends FunSuite {

  test("testApply") {
    CreateLabel.apply(getSpark)
  }

  test("lable test"){
    val path = "hdfs://localhost:9000/traffic/newData-label/size-1.0/10-30-NN"
    val result = getSpark.sparkContext
      .objectFile[(Array[Short], Array[Long])](path).map(_._2.mkString("-")).collect()

    for (elem <- result) {
      println(elem)
    }

    val path2 = "hdfs://localhost:9000/traffic/newData1.0-label/2-150-NNdebug"
    val result2 = getSpark.sparkContext
      .objectFile[(Array[Short], Array[Long])](path2).map(_._2.mkString("-")).collect()

    for (elem <- result2) {
      println(elem)
    }
  }

  test("test the result "){
    val path = "hdfs://localhost:9000/traffic/newData-label/size-1.0/10-30-NN"

    val result = getSpark.sparkContext
      .objectFile[(Array[Short], Array[Long])](path)
      .map(_._2.mkString("-")).collect()

    for (elem <- result) {
      println(elem)
    }
  }

  test("qucik"){
    val kl = (1 to 50).toList
    val r = scala.util.Random
    r.shuffle(kl)
    println(kl)

    val ka = kl.toArray

    quickSort(ka)
    println(ka.mkString(","))

    ka(49) = 30

    println(ka.mkString(","))

    quickSort(ka)
    println(ka.mkString(","))
  }


  test("validate cl"){
    val path_1 = "hdfs://localhost:9000/traffic/newData-label/t1_batch"
    val path_2 = "hdfs://localhost:9000/traffic/newData-label/t2_single"


    val cfg = ClConfig.getClass(true)
    val cl = new CreateLabel(getSpark, cfg)

//    cl.test(path_1,path_2)

    printResult(path_1)
    printResult(path_2)
  }


  test("leng"){
    val p = ArrayBuffer.empty[Int]

    println(p.length)
    println(p.size)

    p += 1

    println(p.length)
    println(p.size)


    var quickArray = Array.empty[Int]

    println(quickArray.isEmpty)
    quickArray = p.toArray

    println(quickArray.isEmpty)
  }

  def printResult(path:String){
    val result = getSpark.sparkContext
      .objectFile[(Array[Short], Array[Long])](path)
      .map(_._2.mkString("-")).collect()

    for (elem <- result) {
      println(elem.substring(0,200))
    }
  }

  def getSpark: SparkSession = {
    val conf = new SparkConf().setAppName("test-storage")
    conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    conf.set("spark.sql.parquet.compression.codec", "uncompressed")
    conf.registerKryoClasses(Array(
      classOf[AssConfig],
      classOf[ClConfig],
      classOf[LogConfig],
      classOf[QryConfig],
      classOf[StoConfig],
      classOf[SynConfig],
      classOf[CorEvaMetric],
      classOf[HPattern],
      classOf[HRepresentation],
      classOf[LPattern],
      classOf[Pattern],
      classOf[Representation],
      classOf[Global],
      classOf[Local],
      classOf[LocalPartitioner],
      classOf[LocalVioPartitioner],

      classOf[QryData],
      classOf[DataLoader]))

    val spark = SparkSession
      .builder()
      .config(conf)
      .master("local[*]")
      .getOrCreate()

    spark
  }
}
