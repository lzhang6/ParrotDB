package org.apache.spark.edu.wpi.dsrg.tscor.config

import org.apache.spark.edu.wpi.dsrg.tscor.stor.{DimenCfg, SketchCfg}
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

object AssConfig extends AbsConfig {
  val dataPath: String = configMap("assDataPath");
  val radiusMin: Int = configMap("assRadiusMin").toInt;
  val radiusMax: Int = configMap("assRadiusMax").toInt;
  val epsilonMin: Float = configMap("assEpsilonMin").toFloat;
  val epsilonStep: Float = configMap("assEpsilonStep").toFloat;
  val vrpMax: Float = configMap("assVrpMax").toFloat;
  val percent: Float = configMap("assPercent").toFloat;

  require(radiusMax >= radiusMin, "radiusMax >= radiusMin")

  override def toString: String = {
    ("\n==> Correlation Evaluation Configuration" +
      "\n * isTraffic    \t%b" +
      "\n * trafficSize  \t%.2f" +
      "\n * dimCfg       \t%s" +
      "\n * sketchCfg    \t%s" +
      "\n * dataPath     \t%s" +
      "\n * radiusMin    \t%d" +
      "\n * radiusMax    \t%d" +
      "\n * epsilonMin   \t%.4f" +
      "\n * epsilonStep  \t%.4f" +
      "\n * percent      \t%.4f" +
      "\n * vrpMax       \t%.4f" +
      "\n").format(
      this.isTraffic,
      this.trafficSize,
      dimCfg.toString,
      sketchCfg.toString,
      dataPath,
      radiusMin,
      radiusMax,
      epsilonMin,
      epsilonStep,
      percent,
      vrpMax)
  }

  override def printCfg(): Unit = Util.writeLog(this.toString, logPath, isPrint = true)

  def getClass(isPrint: Boolean = false): AssConfig = {
    if (isPrint) printCfg();

    new AssConfig(
      this.isTraffic,
      this.trafficSize,
      this.sketchCfg,
      this.dimCfg,

      this.dataPath,
      this.radiusMin,
      this.radiusMax,
      this.epsilonMin,
      this.epsilonStep,
      this.percent,
      this.vrpMax,

      this.logPath)
  }
}

class AssConfig(val isTraffic: Boolean,
                val trafficSize: Float,
                val sketchCfg: SketchCfg,
                val dimCfg: DimenCfg,

                val dataPath: String,
                val radiusMin: Int,
                val radiusMax: Int,
                val epsilonMin: Float,
                val epsilonStep: Float,
                val percent: Float,
                val vrpMax: Float,

                val logPath: String
               ) extends Serializable {}