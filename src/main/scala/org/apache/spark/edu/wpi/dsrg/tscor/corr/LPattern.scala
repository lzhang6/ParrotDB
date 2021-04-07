package org.apache.spark.edu.wpi.dsrg.tscor.corr

import java.util.BitSet

import org.apache.spark.internal.Logging

class LPattern(val base: Array[Byte],
               val weight: Long,
               val radius: Int)
  extends Logging with Serializable {

  def toHPattern(): HPattern ={
    new HPattern(this.base, this.weight, this.radius)
  }
}
