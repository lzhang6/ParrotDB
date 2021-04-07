package org.apache.spark.edu.wpi.dsrg.tscor.corr

import java.util

import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.internal.Logging


class PAA extends Logging with Serializable {
  var bit: util.BitSet = new util.BitSet()

  def this(value: util.BitSet) {
    this()
    bit = value
  }

  def this(value: Array[Byte], bitLen: Int) {
    this()
    bit = Util.cvtArray2BitSet(value, bitLen)
  }

  def calL1Norm(other: PAA, bitLen: Int, sketchLen: Int): Int = {
    val left = Util.cvtBitSet2Array(this.bit, bitLen, sketchLen)
    val right = Util.cvtBitSet2Array(other.bit, bitLen, sketchLen)

    Util.calL1Norm(left, right)
  }

  def calL1Norm(value: Array[Byte], bitLen: Int): Int = {
    val left = Util.cvtBitSet2Array(this.bit, bitLen, value.length)

    Util.calL1Norm(left, value)
  }

  def toArray(bitLen: Int, sketchLen: Int): Array[Byte] = {
    Util.cvtBitSet2Array(this.bit, bitLen, sketchLen)
  }
}
