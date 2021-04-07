package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import java.io.File

import javax.imageio.ImageIO
import org.apache.spark.SparkConf
import org.apache.spark.edu.wpi.dsrg.tscor.config.{AssConfig, ClConfig, LogConfig, QryConfig, StoConfig, SynConfig}
import org.apache.spark.edu.wpi.dsrg.tscor.corr.{CorEvaMetric, HPattern, HRepresentation, LPattern, Pattern, Representation}
import org.apache.spark.edu.wpi.dsrg.tscor.stor.{Global, Local, LocalPartitioner, LocalVioPartitioner}
import org.apache.spark.edu.wpi.dsrg.tscor.util.{DataLoader, QryData}
import org.apache.spark.sql.SparkSession
import org.scalatest.FunSuite

class PngReader$Test extends FunSuite {


//  test("read all"){
//    val pr = new PngReader()
//    pr.read()
//  }

  test("cvtPng2VectorObjectFile"){
    val pr = new PngReader()
    pr.cvtPng2ObjectFile(getSpark)
  }

//  test("cvtOnePng"){
//    val pr = new PngReader()
//    pr.cvtOnePng(getSpark)
//  }

//  test("read one"){
//    val pr = new PngReader()
//    val path = "file:/home/lzhang6/Downloads/traffic/stat-10/Village of Tilton - Traffic Camera 13-0-50 screenshot.png"
//    val width = 128
//    val height = 72
//    val sketch = pr.cvtImage2Vector(path, width, height)
//    println("%2d : %s".format(sketch.length, sketch.map(_.toInt).mkString("-")))
//    println("%2d : %s".format(sketch.length, sketch.mkString("-")))
//  }

//  test("byte sume"){
//    val b1:Short = (32760).toShort
//
//    val b0 = (b1*2000)
//
//    println(Int.MaxValue/256)
//  }

//  test("test"){
//    val a:Array[Array[Array[Short]]] = Array(
//      Array(Array(1,2,3),Array(4,5,6),Array(7,8,9),Array(10,11,12)),
//      Array(Array(13,14,15),Array(16,17,18),Array(18,19,20),Array(21,22,23)),
//      Array(Array(24,25,26),Array(27,28,29),Array(30,31,32),Array(33,34,35)),
//      Array(Array(36,37,38),Array(39,40,41),Array(42,43,44),Array(45,46,47))
//    )
//
//    val pr = new PngReader()
//    val result = pr.cvtArray2Vector(a, 2,2)
//    println(result.mkString("-"))
//  }

//  test("test"){
//    val path = "file:/home/lzhang6/Downloads/traffic/stat-10/Village of Tilton - Traffic Camera 13-0-50 screenshot.png"
//    val pr = new PngReader()
////    pr.cvtImage2Vector(path, 128,72)
//    val width = 128
//    val height = 72
//
//    val newPath = path.drop(5)
//    val bfIm = ImageIO.read(new File(newPath))
//    val data = pr.cvtImageBuffer2Array(bfIm)
//
//    val p = data.map(line => {
//      val newline = line.sliding(width, width)
//        .map(elem => shortMean(elem.map(rgb => shortMean(rgb))))
//      newline.toArray
//    }
//    ).sliding(height, height).map(block => block2Array(block))
//      .toArray.flatten
//
//    println(p.mkString("-"))
//  }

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
