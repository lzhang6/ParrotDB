package org.apache.spark.edu.wpi.dsrg.tscor.config

import org.apache.spark.edu.wpi.dsrg.tscor.stor.{DimenCfg, SketchCfg}
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

object QryConfig extends AbsConfig {
  val dataPath: String = configMap("qryDataPath");
  val outputPath: String = if (this.isTraffic) {
    configMap("qryOutputPath") + "/size-" + this.trafficSize.toString
  } else {
    configMap("qryOutputPath")
  }

  val radius: Int = configMap("qryRadius").toInt;
  val startRadius:Int = configMap("qryStartRadius").toInt;

  val knnNum: Int = configMap("qryKnnNum").toInt;
  val knnK: Int = configMap("qryKnnK").toInt;
  //  val knnMaxPart: Int = configMap("qryKnnMaxPart").toInt;
  val blockThreshold: Float = configMap("qryKnnBlockThres").toFloat;
//  val knnScan: Boolean = false // Util.fetchBoolFromString(configMap("qryKnnScan"))
  val knnLabelPath: String = if (this.isTraffic) {
    val path = configMap("qryKnnLabelPath")
    path.replace("DATASIZE", "size-" + trafficSize.toString)
  } else {
    configMap("qryKnnLabelPath");
  }

  override def toString: String = {
    ("\n==> Index Construction Configuration" +
      "\n * isTraffic       \t%b" +
      "\n * trafficSize     \t%.2f" +
      "\n * dimCfg          \t%s" +
      "\n * sketchCfg       \t%s" +

      "\n * dataPath        \t%s" +
      "\n * outputPath      \t%s" +
      "\n * radius          \t%d" +
      "\n * startRadius     \t%d" +

      "\n * knnNum          \t%d" +
      "\n * knnK            \t%d" +
      //      "\n * knnMaxPart      \t%d" +
      "\n * blockThreshold  \t%.3f" +
//      "\n * knnScan         \t%b" +
      "\n * knnLabelPath    \t%s" +
      "\n").format(
      this.isTraffic,
      this.trafficSize,
      dimCfg.toString,
      sketchCfg.toString,

      dataPath,
      outputPath,
      radius,
      startRadius,
      //      radiusPlus,

      knnNum,
      knnK,
      //      knnMaxPart,
      blockThreshold,
//      knnScan,
      knnLabelPath
    )
  }

  override def printCfg(): Unit = Util.writeLog(this.toString, logPath, true)

  def getClass(isPrint: Boolean = false): QryConfig = {
    if (isPrint) printCfg();

    new QryConfig(
      this.isTraffic,
      this.trafficSize,
      this.sketchCfg,
      this.dimCfg,

      this.dataPath,
      this.outputPath,
      this.radius,
      this.startRadius,
      //      this.radiusPlus,

      this.knnNum,
      this.knnK,
      //      this.knnMaxPart,
      this.blockThreshold,
//      this.knnScan,
      this.knnLabelPath,

      this.outputPath + "/meta2LocalId",
      this.outputPath + "/local",
      this.outputPath + "/vioLocal",
      this.outputPath + "/vioVbf",
      this.outputPath + "/partNum",
      this.outputPath + "/global",

      this.logPath)
  }
}

class QryConfig(val isTraffic: Boolean,
                val trafficSize: Float,
                val sketchCfg: SketchCfg,
                val dimCfg: DimenCfg,

                val dataPath: String,
                val outputPath: String,
                val radius: Int,
                val startRadius: Int,
                //                val radiusPlus: Int,

                val knnNum: Int,
                val knnK: Int,
                //                val knnMaxPart: Int,
                val blockThreshold: Float,
//                val knnScan: Boolean,
                val knnLabelPath: String,

                val meta2LocalIdPath: String,
                val localPath: String,
                val vioLocalPath: String,
                val vioVbfPath: String,
                val partNumPath: String,
                val globalPath: String,

                val logPath: String
               ) extends Serializable {}