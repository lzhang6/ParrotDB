package org.apache.spark.edu.wpi.dsrg.tscor.corr

import java.util.BitSet

import org.apache.spark.internal.Logging

class Representation(val base: Array[Byte], var freq: Long = 0)
  extends Logging with Serializable {

  override def toString: String = {
    s"* Rep: base-> $base, freq-> $freq"
  }
}

