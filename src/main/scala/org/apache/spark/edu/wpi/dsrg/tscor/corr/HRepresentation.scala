package org.apache.spark.edu.wpi.dsrg.tscor.corr

import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.internal.Logging

import scala.collection.mutable.ArrayBuffer

class HRepresentation(val base: Array[Byte],
                      var freq: Long,
                      var meta: String = "empty",
                      val rids: ArrayBuffer[Long] = ArrayBuffer.empty[Long])
  extends Logging with Serializable {

  def this(record: (Array[Byte], Long)) {
    this(record._1, 1L)
    rids += record._2
  }

  def this(base: Array[Byte], rids: ArrayBuffer[Long]) {
    this(base, rids.length)
    this.rids ++= rids.toList
  }

  def setMeta(newMeta: String): Unit = {
    this.meta = newMeta;
  }

  def toQRepresentation(bitLen:Int): QRepresentation = {
    new QRepresentation(this, bitLen)
  }

  def getRids(): Array[Long] = {
    this.rids.toArray
  }

  def getMeta(): String = {
    this.meta
  }

  def exact(sketch: Array[Byte]): Array[(String, Long)] = {
    if (Util.calL1Norm(sketch, this.base) == 0) {
      this.rids.map(rid => (meta, rid)).toArray
    } else {
      Array.empty[(String, Long)]
    }
  }

  override def toString: String = {
    "* HRepresentation: base-> %s, freq-> %d, ridsLength -> %d".format(base.map(_.toString).mkString("-"), this.freq, this.rids.length)
  }

  def equalBase(other: Array[Byte]): Boolean = {
    Util.calL1Norm(this.base, other) == 0
  }

  def toStringRids: String = {
    "\n++ meta: %s, freq: %d, rids: %s".format(meta, freq, rids.toList.mkString("-"))
  }
}
