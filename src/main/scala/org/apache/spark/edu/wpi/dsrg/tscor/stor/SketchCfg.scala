package org.apache.spark.edu.wpi.dsrg.tscor.stor

case class SketchCfg(scopeTop: Float,
                     scopeBottom: Float,
                     cardinality: Int,
                     blockSize: Int) extends Serializable {

  def stripLen: Float = {
    (scopeTop - scopeBottom) / cardinality
  }

  def cvt(value: Float): Byte = {
    ((value - scopeBottom) / stripLen).toByte
  }

  def bitLen: Int = {
    math.ceil(math.log(cardinality) / math.log(2)).toInt
  }


  override def toString: String = (
    "scopeTop: %.2f," +
      "scopeBottom: %.2f," +
      "stripLen: %.2f," +
      "cardinality: %d," +
      "bitLen: %d").format(
    scopeTop,
    scopeBottom,
    stripLen,
    cardinality,
    bitLen)
}
