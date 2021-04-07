package org.apache.spark.edu.wpi.dsrg.tscor.stor

case class DimenCfg(width: Int,
                    height: Int,
                    widthSegLen: Int,
                    heightSegLen: Int) extends Serializable {
  def getWidthSegNum: Int = {
    this.width / this.widthSegLen
  }

  def getHeightSegNum: Int = {
    this.height / this.heightSegLen
  }

  def sketchLen: Int = {
    this.getHeightSegNum * this.getWidthSegNum
  }

  override def toString: String = (
    "width: %d, " +
      "height:%d, " +
      "widthSegLen: %d, " +
      "heightSegLen: %d, " +
      "sketchLen: %d").format(
    width,
    height,
    widthSegLen,
    heightSegLen,
    sketchLen)
}
