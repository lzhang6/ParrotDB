package org.apache.spark.edu.wpi.dsrg.tscor.stor

import org.apache.spark.edu.wpi.dsrg.tscor.corr.{HPattern, LPattern, QPattern}

import scala.collection.immutable.HashSet

object Local extends Serializable {
  def apply(patAry: Array[HPattern], bitLen: Int, sketchLen: Int): Local = new Local(patAry, bitLen, sketchLen)
}

class Local(hpatAry: Array[HPattern], bitLen: Int, sketchLen: Int) extends Serializable {
  val qpats: Array[QPattern] = cvt2Qpatterns(hpatAry, bitLen, sketchLen)

  def cvt2Qpatterns(hpatAry: Array[HPattern], bitLen: Int, sketchLen: Int): Array[QPattern] = {
    hpatAry.map(hpat => hpat.toQPattern(bitLen, sketchLen))
  }

  def knnWithLevel(lpats: Iterable[LPattern], sketch: Array[Byte], bitLen: Int): Array[(Int, Array[Long])] = {
    val hs = HashSet(lpats.toList.map(_.base.mkString("-")): _*)

    val result = qpats.filter(qpat => hs.contains(qpat.base.mkString("-")))
      .flatMap(qpat => qpat.getKnnWithLevel(sketch, bitLen))

    result
  }

  override def toString: String = {
    val size = qpats.length
    s"* Local: QPattern.size-> $size"
  }
}