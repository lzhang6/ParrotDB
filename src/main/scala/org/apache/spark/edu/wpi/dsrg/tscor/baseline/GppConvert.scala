package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import org.apache.spark.edu.wpi.dsrg.tscor.stor.DimenCfg
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

object GppConvert {

  //  def cvt(item: String, dim: DimenCfg): Array[Array[Short]] = {
  //    val record = cvt_align_metric(item, dim)
  //    val (mean, std) = get_mean_variance(record)
  //    stretch_metric(record, mean, std)
  //  }

  def cvt_with_bound(item: String, dim: DimenCfg, bound: Float): Array[Array[Short]] = {
    val record = cvt_align_metric(item, dim)
    val (mean, std) = get_mean_variance(record)
    stretch_metric_bound(record, mean, std, bound)
  }

  def cvt_align_metric(item: String, dim: DimenCfg): Array[Array[Short]] = {
    val lines = item.split("\n")
    val new_lines = lines.dropRight(lines.length - dim.height)
    val record = new_lines.map(line => {
      val elems = line.split(",").map(_.toShort)
      elems.dropRight(elems.length - dim.width)
    })
    record
  }

  def get_mean_variance(record: Array[Array[Short]]): (Double, Double) = {
    val record_flatten = record.flatten.filter(x => x != 0).toList
    val mean = Util.meanShort(record_flatten.map(_.toInt))

    val count = record_flatten.length
    val variance = record_flatten.map(x => math.pow(x - mean, 2)).sum / (count - 1)
    val std = math.sqrt(variance)

    (mean, std)
  }

  //  def stretch_metric(record: Array[Array[Short]], mean: Double, std: Double): Array[Array[Short]] = {
  //    val record_normalize = record.map(line => line.map(elem => ((elem - mean) / std).toFloat))
  //    val max_value = record_normalize.map(_.max).max
  //
  //    //    println("max_value \t", max_value)
  //
  //    record.map(line => line.map(elem => {
  //      if (elem == 0)
  //        elem
  //      else {
  //        val elem_float = ((elem - mean) / std).toFloat
  //        (128 + elem_float * 127 / max_value).toShort
  //      }
  //    })
  //    )
  //  }

  def stretch_metric_bound(record: Array[Array[Short]], mean: Double, std: Double, bound: Float): Array[Array[Short]] = {
    record.map(line => line.map(elem => {
      if (elem == 0)
        elem
      else {
        val elem_float = ((elem - mean) / std).toFloat
        cvt_float_short(elem_float, bound)
      }
    })
    )
  }

  def cvt_float_short(v: Float, bound: Float): Short = {
    val abs_bound = math.abs(bound)

    v match {
      case x if (x >= abs_bound) => 255
      case x if (x <= -1 * abs_bound) => 1
      case _ => (127.0 * v / abs_bound + 128.0).toShort
    }
  }

  //  def DEBUG_get_float_value(record: Array[Array[Short]], mean: Double, std: Double): Array[Float] = {
  //    val record_flatten = record.flatten
  //
  //    record_flatten
  //      .filter(x => x != 0)
  //      .map(elem => ((elem - mean) / std).toFloat)
  //  }

  //  def DEBUG(item: String, dim: DimenCfg): Array[Float] = {
  //    val record = cvt_align_metric(item, dim)
  //    val (mean, std) = get_mean_variance(record)
  //    DEBUG_get_float_value(record, mean, std)
  //  }
}
