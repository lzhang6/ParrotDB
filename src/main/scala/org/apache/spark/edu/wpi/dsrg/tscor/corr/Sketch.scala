package org.apache.spark.edu.wpi.dsrg.tscor.corr

import org.apache.spark.edu.wpi.dsrg.tscor.stor.{DimenCfg, SketchCfg}

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

object Sketch {
  def parse(item: String, dim: DimenCfg, sketchCfg: SketchCfg): (Boolean, Array[Array[Short]]) = {
    val data = item.split("\n").map(line => line.split(",").map(_.toShort))

    if (data.length == dim.height && data(0).length == dim.width) {
      (true, data)
    } else {
      (false, data)
    }
  }

  def cvt(item: Array[Array[Short]], dim: DimenCfg, sketchCfg: SketchCfg): Array[Byte] = {
    val vector = cvtImg2Vector(item, dim.widthSegLen, dim.heightSegLen)
    val sketch = cvtVector2Sketch(vector, sketchCfg)
    sketch
  }

  def cvt(item: Array[Short], dim: DimenCfg, sketchCfg: SketchCfg): Array[Byte] = {
    val data = item.sliding(dim.width, dim.width).toArray
    cvt(data, dim, sketchCfg)
  }

  def cvt_vector(item: Array[Short], dim: DimenCfg, sketchCfg: SketchCfg): Array[Byte] = {
    val vector = item.sliding(dim.widthSegLen, dim.widthSegLen)
      .toArray.map(seg => shortMean(seg))
    cvtVector2Sketch(vector, sketchCfg)
  }

  def hashReduce(iter: Iterator[Array[Byte]]): Array[Representation] = {
    val hm = mutable.HashMap.empty[String, Int]

    for (item <- iter.toSeq) {
      val newItem = item.mkString(",")
      if (hm.contains(newItem)) {
        hm(newItem) += 1
      } else {
        hm += (newItem -> 1)
      }
    }

    val elemAry = new ArrayBuffer[Representation]()
    for (elem <- hm) {
      try {
        val rep = elem._1.split(",").map(_.toByte)
        elemAry += new Representation(rep, elem._2)
      } catch {
        case x: NumberFormatException =>
          println("ERROR:\t %d,%s".format(elem._2, elem._1))
      }
    }

    elemAry.toArray
  }

  def hashReduceWithRid(iter: Iterator[(Long, Array[Byte])]): Array[HRepresentation] = {
    val hm = mutable.HashMap.empty[String, ArrayBuffer[Long]]

    for (item <- iter.toSeq) {
      val newItem = item._2.mkString(",")

      if (hm.contains(newItem)) {
        hm(newItem) += item._1
      } else {
        val rids = ArrayBuffer.empty[Long]
        rids += item._1
        hm += (newItem -> rids)
      }
    }

    val elemAry = new ArrayBuffer[HRepresentation]()
    for (elem <- hm) {
      val rep = elem._1.split(",").map(_.toByte)
      elemAry += new HRepresentation(rep, elem._2)
    }

    elemAry.toArray
  }

  private def cvtVector2Sketch(vector: Array[Float], sketchCfg: SketchCfg): Array[Byte] = {
    vector.map(v => sketchCfg.cvt(v))
  }

  private def cvtImg2Vector(data: Array[Array[Short]], width: Int, height: Int): Array[Float] = {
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
