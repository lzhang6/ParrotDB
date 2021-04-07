package org.apache.spark.edu.wpi.dsrg.tscor.baseline


import java.awt.image.BufferedImage
import java.io.{File, Serializable}

import javax.imageio.ImageIO
import org.apache.spark.edu.wpi.dsrg.tscor.config.TrafficConfig
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

import scala.collection.mutable.ListBuffer

object TrafficProcess {
  def apply(spark: SparkSession, number: Int) = {
    val cfg = TrafficConfig.getClass(isPrint = true)
    val traffic = new TrafficProcess(spark, cfg)
    //    traffic.cvtPng2Object()
//    traffic.mv_data(number)
  }
}

class TrafficProcess(spark: SparkSession, cfg: TrafficConfig) extends Serializable with Logging {
//  def mv_data(number: Int): Unit = {
//    val paths = Util.getFileNextLevelDir(cfg.)
//
//  }

  def cvtPng2Object(): Unit = {
    val stationPaths = Util.getFileNextLevelDir(cfg.readPath)

    val partitionListPath = "/home/lzhang6/Project/scalaWork/TsCorExord/etc/idList.txt"
    val partitionNames = spark.sparkContext.textFile(partitionListPath).map(_.trim).collect()

    for ((stationPath, idx) <- stationPaths.zipWithIndex) {
      //      println("==> start %s".format(stationPath))

      val stationName = stationPath.split("/").last.dropRight(4)

      if (!partitionNames.contains(stationName)) {

        val figPaths = Util.getFileNextLevelDir(stationPath)

        val vectorLb = ListBuffer.empty[(String, String)]
        var rcdNum = 0

        for (figPath <- figPaths) {
          try {
            val newPath = figPath.drop(5)
            val bfIm = ImageIO.read(new File(newPath))

            if (bfIm.getWidth() == cfg.width && bfIm.getHeight() == cfg.height) {
              val data = cvtImageBuffer2GrayScale(bfIm)
              val vector = cvtArray2Vector(data, cfg.widthSegLen, cfg.heightSegLen)

              val imageName = newPath.split("/").last.drop(2).dropRight(4)
              vectorLb += ((imageName, vector.mkString(",")))
              rcdNum += 1

              val imageDataPath = cfg.saveDataPath + "/" + stationName + "/" + imageName

              Util.checkAndRemovePath(imageDataPath)
              spark.sparkContext
                .parallelize[String](data.toSeq.map(_.mkString(",")))
                .coalesce(1)
                .saveAsTextFile(imageDataPath)
            }
          } catch {
            case e1: Exception => println("error: %s".format(figPath))
          }
        }

        try {
          val stationVectorPath = cfg.saveVectorPath + "/" + stationName
          Util.checkAndRemovePath(stationVectorPath)

          spark.sparkContext
            .parallelize[(String, String)](vectorLb.toSeq)
            .saveAsTextFile(stationVectorPath)

          println("--> %d/%d:  %d/%d save to  %s ".format(idx, stationPaths.length, rcdNum, figPaths.length, stationVectorPath))
        } catch {
          case e: Exception => println("error: %s".format(stationName))
        }
      }
    }
  }

  def cvtTif2Object(): Unit = {
    val stationPaths = Util.getFileNextLevelDir(cfg.readPath)
    for ((stationPath, idx) <- stationPaths.zipWithIndex) {
      //      println("==> start %s".format(stationPath))
      val stationName = stationPath.split("/").last.dropRight(4)
      val figPaths = Util.getFileNextLevelDir(stationPath)

      val vectorLb = ListBuffer.empty[(String, String)]
      var rcdNum = 0

      for (figPath <- figPaths) {
        try {
          val newPath = figPath.drop(5)
          val bfIm = ImageIO.read(new File(newPath))

          if (bfIm.getWidth() == cfg.width && bfIm.getHeight() == cfg.height) {
            val data = cvtImageBuffer2GrayScale(bfIm)
            val vector = cvtArray2Vector(data, cfg.widthSegLen, cfg.heightSegLen)

            val imageName = newPath.split("/").last.drop(2).dropRight(4)
            vectorLb += ((imageName, vector.mkString(",")))
            rcdNum += 1

            val imageDataPath = cfg.saveDataPath + "/" + stationName + "/" + imageName

            Util.checkAndRemovePath(imageDataPath)
            spark.sparkContext
              .parallelize[String](data.toSeq.map(_.mkString(",")))
              .coalesce(1)
              .saveAsTextFile(imageDataPath)
          }
        } catch {
          case e1: Exception => println("error: %s".format(figPath))
        }
      }

      try {
        val stationVectorPath = cfg.saveVectorPath + "/" + stationName
        Util.checkAndRemovePath(stationVectorPath)

        spark.sparkContext
          .parallelize[(String, String)](vectorLb.toSeq)
          .saveAsTextFile(stationVectorPath)

        println("--> %d/%d:  %d/%d save to  %s ".format(idx, stationPaths.length, rcdNum, figPaths.length, stationVectorPath))
      } catch {
        case e: Exception => println("error: %s".format(stationName))
      }
    }

  }

  def cvtTif2Object2(newPath: String): Unit = {
    val bfIm = ImageIO.read(new File(newPath))
    println(bfIm.getWidth())
    println(bfIm.getHeight())

    val data = cvtImageBuffer2GrayScale2(bfIm)
    val vector = cvtArray2Vector(data, 50, 50)
    println(vector.mkString("-"))
  }


  private def cvtImageBuffer2GrayScale(im: BufferedImage): Array[Array[Short]] = {
    val data = Array.ofDim[Short](im.getHeight(), im.getWidth())

    for (y <- 0 until im.getHeight) {
      for (x <- 0 until im.getWidth()) {
        val color = im.getRGB(x, y)
        val rgb = color2RGB(color)
        data(y)(x) = color2GrayScale(rgb)
        //        println(("x %d, y %d: %d, r: %d, g: %d, b: %d").format(x, y, color, rgb(0), rgb(1), rgb(2)))
      }
    }
    data
  }

  private def cvtImageBuffer2GrayScale2(im: BufferedImage): Array[Array[Short]] = {
    val data = Array.ofDim[Short](im.getHeight(), im.getWidth())

    for (y <- 0 until im.getHeight) {
      for (x <- 0 until im.getWidth()) {


        val color = im.getRGB(x, y)
        val rgb = color2RGB(color)
        data(y)(x) = color2GrayScale(rgb)
        //        println(("x %d, y %d: %d, r: %d, g: %d, b: %d").format(x, y, color, rgb(0), rgb(1), rgb(2)))
      }
    }
    data
  }

  private def color2RGB(color: Int): Array[Short]

  = {
    val r = (color >> 16) & 0xff
    val g = (color >> 8) & 0xff
    val b = color & 0xff
    Array(r.toShort, g.toShort, b.toShort)
  }

  private def color2GrayScale(rgb: Array[Short]): Short

  = {
    //    ( (0.3 * R) + (0.59 * G) + (0.11 * B) )

    val gray = rgb(0) * 0.3 + rgb(1) * 0.59 + rgb(2) * 0.11
    gray.toShort
  }

  def cvtArray2Vector(data: Array[Array[Short]], width: Int, height: Int): Array[Float] = {
    data.map(line => {
      val newline = line.sliding(width, width)
        .map(elem => shortMean(elem))
      newline.toArray
    }
    ).sliding(height, height)
      .map(block => block2Array(block))
      .toArray.flatten
  }

  private def shortMean(shortAry: Array[Short]): Float

  = {
    val total = shortAry.map(x => x.toInt).sum
    (total * 1.0 / shortAry.length).toFloat
  }

  private def shortMean(floatAry: Array[Float]): Float

  = {
    val total = floatAry.sum
    total / floatAry.length
  }

  private def block2Array(block: Array[Array[Float]]): Array[Float]

  = {
    val blockTranspose = Array.ofDim[Float](block(0).length, block.length)
    for (i <- block.indices) {
      for (j <- block(0).indices) {
        blockTranspose(j)(i) = block(i)(j)
      }
    }

    blockTranspose.map(elem => shortMean(elem))
  }
}