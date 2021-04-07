package org.apache.spark.edu.wpi.dsrg.tscor.config

import org.apache.spark.edu.wpi.dsrg.tscor.stor.{DimenCfg, SketchCfg}
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

object StoConfig extends AbsConfig {
  val dataPath: String = configMap("stoDataPath");
  val vioNumPerSplit: Int = configMap("stoVioNumPerSplit").toInt
  val vioGroupPercent: Float = configMap("stoVioGroupPercent").toFloat

  val outputPath: String = if (this.isTraffic) {
    configMap("stoOutputPath") + "/size-" + this.trafficSize.toString
  } else {
    configMap("stoOutputPath")
  };

  override def toString: String

  = {
    ("\n==> Index Construction Configuration" +
      "\n * isTraffic       \t%b" +
      "\n * trafficSize     \t%.2f" +
      "\n * dimCfg          \t%s" +
      "\n * sketchCfg       \t%s" +
      "\n * dataPath        \t%s" +

      "\n * vioNumPerSplit  \t%d" +
      "\n * vioGroupPercent \t%.3f" +

      "\n * outputPath      \t%s" +

      //      "\n * meta2LocalId    \t%s" +
      //      "\n * localPath       \t%s" +
      //      "\n * vioLocalPath    \t%s" +
      //      "\n * vioVbfPath      \t%s" +
      //      "\n * partNumPath     \t%s" +
      //      "\n * globalPath      \t%s" +

      "\n").format(
      this.isTraffic,
      this.trafficSize,
      dimCfg.toString,
      sketchCfg.toString,
      dataPath,

      vioNumPerSplit,
      vioGroupPercent,

      outputPath

      //      this.outputPath + "/meta2LocalId",
      //      this.outputPath + "/local",
      //      this.outputPath + "/vioLocal",
      //      this.outputPath + "/vioVbf",
      //      this.outputPath + "/partNum",
      //      this.outputPath + "/global"
    )
  }

  override def printCfg(): Unit
  = Util.writeLog(this.toString, logPath, true)

  def getClass(isPrint: Boolean = false): StoConfig = {
    if (isPrint) printCfg();

    new StoConfig(
      this.isTraffic,
      this.trafficSize,
      this.sketchCfg,
      this.dimCfg,

      this.dataPath,
      this.vioNumPerSplit,
      this.vioGroupPercent,

      this.outputPath,
      this.outputPath + "/meta2LocalId",
      this.outputPath + "/local",
      this.outputPath + "/vioLocal",
      this.outputPath + "/vioVbf",
      this.outputPath + "/partNum",
      this.outputPath + "/global",

      this.logPath)
  }

  Util.hdfsMakeDir(this.outputPath)
}

class StoConfig(val isTraffic: Boolean,
                val trafficSize: Float,
                val sketchCfg: SketchCfg,
                val dimCfg: DimenCfg,

                val dataPath: String,
                val vioNumPerSplit: Int,
                val vioGroupPercent: Float,

                val outputPath: String,

                val meta2LocalIdPath: String,
                val localPath: String,
                val vioLocalPath: String,
                val vioVbfPath: String,
                val partNumPath: String,
                val globalPath: String,

                val logPath: String
               ) extends Serializable {}

