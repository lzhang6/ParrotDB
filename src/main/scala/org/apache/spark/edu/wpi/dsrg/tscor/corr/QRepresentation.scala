package org.apache.spark.edu.wpi.dsrg.tscor.corr

import org.apache.spark.internal.Logging

import scala.collection.mutable.ArrayBuffer

class QRepresentation(val base_paa: PAA,
                      var freq: Long,
                      var meta: String = "empty",
                      val rids: ArrayBuffer[Long] = ArrayBuffer.empty[Long])
  extends Logging with Serializable {

  def this(hrep: HRepresentation, bitLen: Int) {
    this(new PAA(hrep.base, bitLen), hrep.freq, hrep.meta)
    this.rids ++= hrep.getRids()
  }

  def getRids(): Array[Long] = {
    this.rids.toArray
  }

  def getMeta(): String = {
    this.meta
  }
}
