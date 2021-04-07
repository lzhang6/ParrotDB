package org.apache.spark.edu.wpi.dsrg.tscor.config

import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

object SynConfig extends AbsConfig {
  val meta: String = configMap("synMeta");
  val rhs: String = configMap("synRhs");
  val rid: String = configMap("synRid");
  val textFieldSize: Int = configMap("synTextFieldSizeK").toInt;
  val rhsDim: Int = configMap("synRhsDim").toInt;
  val valueNoiseStrength: Float = configMap("synValueNoiseStrength").toFloat
  //  val radius: Int = configMap("synRadius").toInt;

  val partNum: Int = (configMap("synDataSizeG").toFloat / configMap("synPartitionSizeG").toFloat).toInt
  val patternNum: Int = partNum
  val fi: Float = configMap("synFi").toFloat
  //  val valuePercentage: Float = configMap("synValuePercentage").toFloat

  def savePath(opt: Int = 1): String = {
    opt match {
      case 1 => configMap("synSavePath") + "/syn-" + partNum + "-" + rhsDim + "-" + valueNoiseStrength + "-" + fi;
      case 2 => configMap("synSavePath") + "/schema"
      case 3 => configMap("synSavePath") + "/syn-" + partNum + "-" + rhsDim + "-" + valueNoiseStrength + "-" + fi+"-ts"
      case 4 => configMap("synSavePath") + "/syn-" + partNum + "-" + rhsDim + "-" + valueNoiseStrength + "-" + fi+"-tsrid"
    }
  }

  val rcdNumPerPart: Int = {
    val compressRatio = 0.6563
    val recordBytes = (4 + rhsDim * 4 + textFieldSize * 1024) * compressRatio
    val partitionSizeBytes = configMap("synPartitionSizeG").toFloat * 1024 * 1024 * 1024
    (partitionSizeBytes / recordBytes).toInt
  }

  override def toString: String = {
    ("\n==> Synthetic Data Configuration" +
      "\n * savePath        \t%s" +
      "\n * DatasetSize     \t%s GB" +
      "\n * PartitionSize   \t%s GB" +
      "\n * meta            \t%s" +
      "\n * rhs             \t%s" +
      "\n * rid             \t%s" +
      "\n * textFieldSize   \t%d" +
      "\n * rhsDim          \t%d" +
      "\n * noiseStrength   \t%.2f" +
      //      "\n * valuePercentage \t%.2f" +
      "\n * partitionNum    \t%d" +
      "\n * patternNum      \t%d" +
      "\n * rcdNumPerPart   \t%d" +
      "\n * fi              \t%.2f" +
      "\n * logPath         \t%s" +
      "\n").format(
      this.savePath(1),
      configMap("synDataSizeG"),
      configMap("synPartitionSizeG"),
      this.meta,
      this.rhs,
      this.rid,
      this.textFieldSize,
      this.rhsDim,
      this.valueNoiseStrength,
      //      this.valuePercentage,
      //      this.radius,
      this.partNum,
      this.patternNum,
      this.rcdNumPerPart,
      this.fi,
      this.logPath)
  }

  def printCfg(): Unit = Util.writeLog(this.toString, logPath, true)

  def getClass(isPrint: Boolean = false): SynConfig = {
    if (isPrint) printCfg();

    new SynConfig(
      this.savePath(1),
      this.savePath(2),
      this.savePath(3),
      this.savePath(4),
      this.meta,
      this.rhs,
      this.rid,
      this.textFieldSize,
      this.rhsDim,
      this.valueNoiseStrength,
      //      this.valuePercentage,
      //      this.radius,
      this.partNum,
      this.patternNum,
      this.rcdNumPerPart,
      this.fi,
      this.logPath)
  }
}

class SynConfig(
                 val savePath: String,
                 val schemaPath: String,
                 val tsPath: String,
                 val tsridPath: String,
                 val meta: String,
                 val rhs: String,
                 val rid: String,
                 val textFieldSize: Int,
                 val rhsDim: Int,
                 val valueNoiseStrength: Float,
                 //                 val valuePercentage: Float,
                 //                 val radius: Int,
                 val partNum: Int,
                 val patternNum: Int,
                 val rcdNumPerPart: Int,
                 val fi: Float,
                 val logPath: String
               ) extends Serializable {}