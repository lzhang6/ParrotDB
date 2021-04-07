package org.apache.spark.edu.wpi.dsrg.tscor.stor

import org.apache.spark.edu.wpi.dsrg.tscor.corr.HRepresentation
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

import scala.collection.mutable.HashMap

object VioPatLocal extends Serializable {
  def apply(hrepAry: Array[HRepresentation]): VioPatLocal = new VioPatLocal(hrepAry)
}

class VioPatLocal(hrepAry: Array[HRepresentation]) extends Serializable {
  val hrepshm: HashMap[String, HRepresentation] = cvt2HrepHm(hrepAry)

  private def cvt2HrepHm(hrepAry: Array[HRepresentation]): HashMap[String, HRepresentation] = {
    val newHrepsHm = HashMap.empty[String, HRepresentation]
    newHrepsHm ++= hrepAry.map(hrep => (hrep.base.mkString("-"), hrep))
    newHrepsHm
  }

  def get_o_pattern_with_level(sketch: Array[Byte]): Array[(String, Array[(Int, Array[Long])])] ={
    this.hrepshm.values.toArray
      .map(hrep => (hrep.meta, Array((Util.calL1Norm(hrep.base, sketch), hrep.getRids()))))
  }

  def get_o_misc(sketch: Array[Byte], radius: Int): Array[(String, Array[(Int, Array[Long])])] = {
    this.hrepshm.values.toArray
      .filter(hrep => Util.calL1Norm(hrep.base, sketch) < radius)
      .map(hrep => (hrep.meta, Array((Util.calL1Norm(hrep.base, sketch), hrep.getRids()))))
  }
}
