package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import java.io.File

import org.apache.spark.SparkConf
import org.apache.spark.edu.wpi.dsrg.tscor.config.TrafficConfig
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite
import javax.imageio.ImageIO

class TrafficProcess$Test extends FunSuite {

  test("test") {
    val cfg = TrafficConfig.getClass(isPrint = true)
    val traffic = new TrafficProcess(getSpark, cfg)
    traffic.cvtPng2Object()
  }

  test("tif"){
    val path = "/home/lzhang6/Desktop/cvt/s1/2.tif"
    val bfIm = ImageIO.read(new File(path))
    println(bfIm.getWidth())
    println(bfIm.getHeight())

    val r = bfIm.getData()
    println(r.getHeight)
    println(r.getWidth)

//    val data = Array.ofDim[Short](bfIm.getHeight(), bfIm.getWidth())

    for (y <- 0 until bfIm.getHeight) {
      for (x <- 0 until bfIm.getWidth()) {
        val p = r.getDataElements(x,y,null).asInstanceOf[Int]
//        data(y)(x) = p
        println(p)
      }
    }
  }

  test("head") {
    val path = "/home/lzhang6/DB/runTraffic/test/ee.mp4"
    val p = path.split("/").last
    println(p)
    println(p.dropRight(4))

    //    val t = p.split(".").head
    //    println(p.split(".").head)
  }

  def getSpark: SparkSession = {
    val conf = new SparkConf().setAppName("test-storage")
    conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    conf.set("spark.sql.parquet.compression.codec", "uncompressed")
    //    conf.registerKryoClasses(Array(
    //      classOf[AssConfig],
    //      classOf[ClConfig],
    //      classOf[LogConfig],
    //      classOf[QryConfig],
    //      classOf[StoConfig],
    //      classOf[SynConfig],
    //      classOf[CorEvaMetric],
    //      classOf[HPattern],
    //      classOf[HRepresentation],
    //      classOf[LPattern],
    //      classOf[Pattern],
    //      classOf[Representation],
    //      classOf[Global],
    //      classOf[Local],
    //      classOf[LocalPartitioner],
    //      classOf[LocalVioPartitioner],
    //      classOf[QryData],
    //      classOf[DataLoader]))

    val spark = SparkSession
      .builder()
      .config(conf)
      .master("local[*]")
      .getOrCreate()

    spark
  }
}
