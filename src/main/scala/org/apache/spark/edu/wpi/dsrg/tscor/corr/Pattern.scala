package org.apache.spark.edu.wpi.dsrg.tscor.corr

import java.util.BitSet

import org.apache.spark.internal.Logging

import scala.collection.mutable.ArrayBuffer
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

class Pattern(val base: Array[Byte],
              var weight: Long,
              var radius: Int,
              val reps: ArrayBuffer[Representation] = ArrayBuffer.empty[Representation])
  extends Logging with Serializable {

  def this(rep: Representation) {
    this(rep.base, 0, 0)
    mergeRep(rep, 0)
  }

  def this(rep: Representation, radius: Int) {
    this(rep.base, 0, radius)
    mergeRep(rep, radius)
  }

  final def mergeRep(rep: Representation, newRadius: Int): Boolean = {
    if (this.radius <= newRadius && this.calL1Norm(rep) <= newRadius) {
      this.weight += rep.freq;
      this.radius = newRadius;
      this.reps += rep;

      true;
    } else {
      false;
    }
  }

  def getBaseStr: String = {
    val result = this.base.mkString("-")
    result
  }

  def getReps: Array[Representation] = {
    this.reps.toArray
  }

  def calL1Norm(rep: Representation): Int = {
    Util.calL1Norm(this.base, rep.base)
  }

  override def toString: String = {

    //    val repsFreq = reps.map(_.freq).mkString(",")
    //    s"* Pattern: base-> $base, weight-> $weight, radius-> $radius, repsFreq-> $repsFreq"
    s"* Pattern: base-> $base, weight-> $weight, radius-> $radius"
  }
}