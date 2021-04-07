package org.apache.spark.edu.wpi.dsrg.tscor.corr

import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.internal.Logging

import scala.collection.mutable.ArrayBuffer

class HPattern(val base: Array[Byte],
               var weight: Long,
               var radius: Int,
               val reps: ArrayBuffer[HRepresentation] = ArrayBuffer.empty[HRepresentation])
  extends Logging with Serializable {

  def this(rep: HRepresentation) {
    this(rep.base, 0, 0)
    mergeHrep(rep, 0)
  }

  def this(rep: HRepresentation, radius: Int) {
    this(rep.base, 0, radius)
    mergeHrep(rep, radius)
  }

  def this(baseH: Array[Byte], weightH: Long, radiusH: Int, hrepsH: Array[HRepresentation]) {
    this(baseH, weightH, radiusH)
    this.reps ++= hrepsH
  }

  def mergeHrep(rep: HRepresentation, newRadius: Int): Boolean = {
    if (this.radius <= newRadius && this.calL1Norm(rep) <= newRadius) {
      this.weight += rep.freq;
      this.radius = newRadius;
      this.reps += rep;

      true;
    } else {
      false;
    }
  }

  def calL1Norm(rep: HRepresentation): Int = {
    calL1Norm(rep.base)
  }

  def calL1Norm(other: Array[Byte]): Int = {
    Util.calL1Norm(this.base, other)
  }

  def getBaseStr(): String = {
    val result = this.base.mkString("-")
    result
  }

  def toQPattern(bitLen: Int, sketchLen: Int): QPattern = {
    new QPattern(this,bitLen, sketchLen )
  }

  def getLPattern(): LPattern = {
    new LPattern(this.base, this.weight, this.radius)
  }

  def getLPatternWithoutWeight(): LPattern = {
    new LPattern(this.base, 0, this.radius)
  }

  def getReps(): Array[HRepresentation] = {
    this.reps.toArray
  }

  def getQreps(bitLen:Int): Array[QRepresentation] = {
    this.reps.map(rep => rep.toQRepresentation(bitLen)).toArray
  }

  def outSortedHPattern(): HPattern = {
    val newHp = new HPattern(this.base, this.weight, this.radius)
    val newReps = this.getReps().sortWith(_.freq > _.freq)
    newHp.reps ++= newReps

    newHp
  }

  def queryExact(queryBase: Array[Byte]): Array[Long] = {
    val matchedRids = ArrayBuffer.empty[Long]

    if (this.radius == 0) { // pviot-0 case
      if (this.calL1Norm(queryBase) == 0) {
        matchedRids ++= this.getReps().flatMap(_.getRids())
      }
    } else { // pivot-r case
      if (this.calL1Norm(queryBase) <= radius) {
        for (hrep <- this.getReps()) {
          if (hrep.equalBase(queryBase)) {
            matchedRids ++= hrep.getRids()
          }
        }
      }
    }

    matchedRids.toArray
  }

  def queryKnn(): Array[Long] = {
    this.getReps().flatMap(_.getRids())
  }

  override def toString: String = {
    s"* HPattern: base-> $base, weight-> $weight, radius-> $radius"
    "* HPattern: base-> %s, weight-> %d, radius-> %d".format(base.map(_.toString).mkString("-"), weight, radius)
  }
}
