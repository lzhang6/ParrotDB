package org.apache.spark.edu.wpi.dsrg.tscor.config

import org.apache.spark.edu.wpi.dsrg.tscor.stor.{DimenCfg, SketchCfg}
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

object TrafficConfig extends AbsConfig {
  val readPath: String = configMap("TrafficReadPath");
  val savePath: String = configMap("TrafficSavePath");
  val saveVectorPath: String = configMap("TrafficPartitionSizePath");
  val width: Int = configMap("TrafficWidth").toInt
  val height: Int = configMap("TrafficHeight").toInt
  val widthSegLen: Int = configMap("TrafficWidthSegLen").toInt
  val heightSegLen: Int = configMap("TrafficHeightSegLen").toInt
  val gpp_bound: Float = configMap("GPP_BOUND").toFloat

  override def printCfg(): Unit = Util.writeLog(this.toString, logPath, true)

  def getClass(isPrint: Boolean = false): TrafficConfig = {
    new TrafficConfig(
      this.sketchCfg,
      this.dimCfg,
      this.readPath,
      this.savePath,
      this.saveVectorPath,
      this.width,
      this.height,
      this.widthSegLen,
      this.heightSegLen,
      this.logPath,
      this.gpp_bound)
  }
}

class TrafficConfig(
                     val sketchCfg: SketchCfg,
                     val dimCfg: DimenCfg,
                     val readPath: String,
                     val saveDataPath: String,
                     val saveVectorPath: String,
                     val width: Int,
                     val height: Int,
                     val widthSegLen: Int,
                     val heightSegLen: Int,
                     val logPath: String,
                     val gpp_bound: Float
                   ) extends Serializable {}