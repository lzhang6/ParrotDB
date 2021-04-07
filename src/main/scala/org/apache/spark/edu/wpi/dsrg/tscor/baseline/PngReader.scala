package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import java.awt.image.BufferedImage
import java.io.File

import javax.imageio.ImageIO
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

import scala.collection.mutable.ListBuffer

object PngReader extends Logging {
  def apply(): PngReader = new PngReader()
}

class PngReader {
  //  def read(): Unit = {
  //    //    val path = "/Users/lzhang6/Downloads/traffic"
  //    val path = "/home/lzhang6/Downloads/traffic/stat-10/"
  //    val hSegLen = 128
  //    val vSegLen = 72
  //
  //    val filePaths = Util.getFileNextLevelDir(path)
  //    for ((path, idx) <- filePaths.zipWithIndex) {
  //      val sketch = cvtImage2Vector(path, hSegLen, vSegLen)
  //      println("%2d, %2d : %s".format(idx, sketch.length, sketch.map(_.toInt).mkString("-")))
  //      //      println("%2d, %2d ".format(idx,sketch.length))
  //    }
  //  }

  //  def cvtOnePng(spark: SparkSession): Unit = {
  //    val path = "/Users/lzhang6/od/traffic/stat-10/Village of Tilton - Traffic Camera 13-1-9 screenshot (1).png"
  //    val bfIm = ImageIO.read(new File(path))
  //    println(bfIm.getWidth())
  //    println(bfIm.getHeight())
  //
  //    val data = cvtImageBuffer2Array2(bfIm)
  //
  //    spark.sparkContext.parallelize(data).coalesce(1).saveAsObjectFile("/Users/lzhang6/project/scalaWork/video/2")
  //  }

  //  def cvtPng2ObjectFile(spark: SparkSession): Unit = {
  //    val path = "/Users/lzhang6/od/traffic/"
  //    val savePath = "/Users/lzhang6/project/scalaWork/video/"
  //
  //    val filePaths = Util.getFileNextLevelDir(path)
  //
  //    val width = 1280
  //    val height = 720
  //
  //    for (station <- filePaths) {
  //      val stationName = station.split("/").last
  //      println("--> start %s, %s".format(stationName, station))
  //      val figPaths = Util.getFileNextLevelDir(station)
  //
  //      val dataLb = ListBuffer.empty[(Int, Array[Array[Array[Short]]])]
  //
  //      for ((figPath, idx) <- figPaths.zipWithIndex if idx < 50) {
  //
  //        val newPath = figPath.drop(5)
  //        val bfIm = ImageIO.read(new File(newPath))
  //
  //        if (bfIm.getWidth() == width && bfIm.getHeight() == height) {
  //          val data = cvtImageBuffer2Array(bfIm)
  //          dataLb += ((idx, data))
  //          print("%d/%d ".format(idx + 1, figPaths.length))
  //        } else {
  //          print("-[%d/%d]- ".format(idx + 1, figPaths.length))
  //        }
  //      }
  //
  //      spark.sparkContext
  //        .parallelize[(Int, Array[Array[Array[Short]]])](dataLb.toList)
  //        .saveAsObjectFile(savePath + stationName)
  //
  //      println("--> save to %s".format(savePath + stationName))
  //    }
  //  }


  def cvtPng2ObjectFile(spark: SparkSession): Unit = {
    //    val path = "/Users/lzhang6/od/traffic/"
    val path = "/home/lzhang6/Downloads/traffic"
    //    val savePath = "/Users/lzhang6/project/scalaWork/video/"
    val saveDataPath = "/home/lzhang6/DB/video/data/"
    val saveVectorPath = "/home/lzhang6/DB/video/vector/"

    val filePaths = Util.getFileNextLevelDir(path)

    val namelist = List("pic")

    val width = 640
    val height = 360

    for (station <- filePaths) {
      val stationName = station.split("/").last
      if (namelist.contains(stationName)) {
        println("--> start %s, %s".format(stationName, station))
        val figPaths = Util.getFileNextLevelDir(station)
        val dataLb = ListBuffer.empty[(Int, Array[Array[Short]])]
        val vectorLb = ListBuffer.empty[(Int, Array[Float])]
        var rcdNum = 0

        for ((figPath, idx) <- figPaths.zipWithIndex) {
          val newPath = figPath.drop(5)
          val bfIm = ImageIO.read(new File(newPath))

          if (bfIm.getWidth() == width && bfIm.getHeight() == height) {
            val data = cvtImageBuffer2GrayScale(bfIm)
            val vector = cvtArray2Vector(data, width / 10, height / 10)
            dataLb += ((idx, data))
            vectorLb += ((idx, vector))
            rcdNum += 1
          }
        }

        Util.checkAndRemovePath(saveDataPath + stationName)
        Util.checkAndRemovePath(saveVectorPath + stationName)
        spark.sparkContext
          .parallelize[(Int, Array[Array[Short]])](dataLb.toList)
          .saveAsObjectFile(saveDataPath + stationName)

        spark.sparkContext
          .parallelize[(Int, Array[Float])](vectorLb.toList)
          .saveAsObjectFile(saveVectorPath + stationName)
        println("--> %d/%d save to %s, %s ".format(rcdNum, figPaths.length,
          saveDataPath + stationName, saveVectorPath + stationName))
      }
    }
  }

  //  def cvtPng2VectorObjectFile(spark: SparkSession): Unit = {
  //    //    val path = "/Users/lzhang6/od/traffic/"
  //    val path = "/home/lzhang6/Downloads/traffic"
  //    //    val savePath = "/Users/lzhang6/project/scalaWork/video/"
  //    val savePath = "/home/lzhang6/DB/video"
  //
  //    val filePaths = Util.getFileNextLevelDir(path)
  //
  //    val width = 1280
  //    val height = 720
  //
  //    for (station <- filePaths) {
  //      val stationName = station.split("/").last
  //      //      val namelist = List("stat-12", "stat-13", "stat-14", "stat-15", "stat-6", "stat-8")
  //
  //      //      if (!namelist.contains(stationName)) {
  //      println("--> start %s, %s".format(stationName, station))
  //      val figPaths = Util.getFileNextLevelDir(station)
  //
  //      val dataLb = ListBuffer.empty[(Int, Array[Float])]
  //
  //      for ((figPath, idx) <- figPaths.zipWithIndex) {
  //        print("%d/%d ".format(idx + 1, figPaths.length))
  //
  //        val newPath = figPath.drop(5)
  //        val bfIm = ImageIO.read(new File(newPath))
  //
  //        if (bfIm.getWidth() == width && bfIm.getHeight() == height) {
  //          val data = cvtImageBuffer2Array(bfIm)
  //          val vector = cvtArray2Vector(data, width / 10, height / 10)
  //
  //          dataLb += ((idx, vector))
  //
  //        } else {
  //          print("-[%d/%d]- ".format(idx + 1, figPaths.length))
  //        }
  //      }
  //
  //      Util.checkAndRemovePath(savePath + stationName)
  //      spark.sparkContext
  //        .parallelize[(Int, Array[Float])](dataLb.toList)
  //        .saveAsObjectFile(savePath + stationName)
  //      println("--> save to %s".format(savePath + stationName))
  //    }
  //    //    }
  //  }


  //  def cvtImage2Vector(path: String, hSegLen: Int, vSegLen: Int): Array[Float] = {
  //    val newPath = path.drop(5)
  //    val bfIm = ImageIO.read(new File(newPath))
  //    println("width: %d, height: %d".format(bfIm.getWidth(), bfIm.getHeight()))
  //    //    println("width: %d, height: %d , path: %s".format(bfIm.getWidth(), bfIm.getHeight(), path))
  //    val data = cvtImageBuffer2Array(bfIm)
  //    val vector = cvtArray2Vector(data, hSegLen, vSegLen)
  //    vector
  //  }

  //  def cvtImageBuffer2Array(im: BufferedImage): Array[Array[Array[Short]]] = {
  //    val data = Array.ofDim[Short](im.getHeight(), im.getWidth(), 3)
  //
  //    for (y <- 0 until im.getHeight) {
  //      for (x <- 0 until im.getWidth()) {
  //        val color = im.getRGB(x, y)
  //        val rgb = color2RGB(color)
  //        data(y)(x) = rgb
  //        //        println(("x %d, y %d: %d, r: %d, g: %d, b: %d").format(x, y, color, rgb(0), rgb(1), rgb(2)))
  //      }
  //    }
  //    data
  //  }

  def cvtImageBuffer2GrayScale(im: BufferedImage): Array[Array[Short]] = {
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

  def cvtImageBuffer2Array2(im: BufferedImage): Array[Array[Int]] = {
    val data = Array.ofDim[Int](im.getHeight(), im.getWidth())

    for (y <- 0 until im.getHeight) {
      for (x <- 0 until im.getWidth()) {
        val color = im.getRGB(x, y)
        data(y)(x) = color
        //        println(("x %d, y %d: %d, r: %d, g: %d, b: %d").format(x, y, color, rgb(0), rgb(1), rgb(2)))
      }
    }
    data
  }

  private def color2RGB(color: Int): Array[Short] = {
    val r = (color >> 16) & 0xff
    val g = (color >> 8) & 0xff
    val b = color & 0xff
    Array(r.toShort, g.toShort, b.toShort)
  }

  private def color2GrayScale(rgb: Array[Short]): Short = {
    //    ( (0.3 * R) + (0.59 * G) + (0.11 * B) )

    val gray = rgb(0) * 0.3 + rgb(1) * 0.59 + rgb(2) * 0.11
    gray.toShort
  }

  //  def cvtArray2Vector(data: Array[Array[Array[Short]]], width: Int, height: Int): Array[Float] = {
  //    data.map(line => {
  //      val newline = line.sliding(width, width)
  //        .map(elem => shortMean(elem.map(rgb => shortMean(rgb))))
  //      newline.toArray
  //    }
  //    ).sliding(height, height)
  //      .map(block => block2Array(block))
  //      .toArray.flatten
  //  }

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


  private def shortMean(shortAry: Array[Short]): Float = {
    val total = shortAry.map(x => x.toInt).sum
    (total * 1.0 / shortAry.length).toFloat
  }

  private def shortMean(floatAry: Array[Float]): Float = {
    val total = floatAry.sum
    total / floatAry.length
  }

  private def block2Array(block: Array[Array[Float]]): Array[Float] = {
    val blockTranspose = Array.ofDim[Float](block(0).length, block.length)
    for (i <- block.indices) {
      for (j <- block(0).indices) {
        blockTranspose(j)(i) = block(i)(j)
      }
    }

    blockTranspose.map(elem => shortMean(elem))
  }
}
