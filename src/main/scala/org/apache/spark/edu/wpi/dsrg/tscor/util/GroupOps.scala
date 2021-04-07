package org.apache.spark.edu.wpi.dsrg.tscor.util

import java.io.Serializable

import org.apache.spark.edu.wpi.dsrg.tscor.corr.{HRepresentation, LPattern, _}
import org.apache.spark.edu.wpi.dsrg.tscor.stor.Local
import org.apache.spark.internal.Logging

import scala.collection.mutable.ArrayBuffer
import scala.math.log10
import scala.util.control.Breaks.{break, breakable}

object GroupOps extends Logging with Serializable {

  /** Grouping without Rid, Used in Assessment phase
    */
  def ballPartitionWithoutRid(db: Array[Representation], radius: Int):
  (Long, Array[Representation], Array[Pattern]) = {
    val totalNum = db.map(_.freq).sum

    val items = ArrayBuffer.empty[Representation];
    val data = db.sortWith(_.freq > _.freq);
    items ++= data;

    val patAry = new ArrayBuffer[Pattern]();
    val unclustItems = ArrayBuffer.empty[Representation];

    do {
      val cl = items(0);
      items.remove(0);

      var isPivot = true;
      breakable(for (ce <- patAry) {
        if (Util.calL1Norm(cl.base, ce.base) <= 2 * radius) {
          isPivot = false;
          break();
        }
      })

      if (isPivot) {
        val newPat = new Pattern(cl, 0)
        val itemsLength = items.length

        for (it <- (0 until itemsLength).reverse) {
          val ct = items(it)
          if (Util.calL1Norm(cl.base, ct.base) <= radius) {
            newPat.mergeRep(ct, radius);
            items.remove(it)
          }
        }

        val unclustItemsLength = unclustItems.length
        for (uit <- (0 until unclustItemsLength).reverse) {
          val uct = unclustItems(uit)
          if (Util.calL1Norm(cl.base, uct.base) <= radius) {
            newPat.mergeRep(uct, radius);
            unclustItems.remove(uit)
          }
        }

        patAry += newPat;
      } else {
        unclustItems += cl
      }
    } while (!items.isEmpty)

    (totalNum, unclustItems.toArray, patAry.toArray)
  }

  def splitPatVioWithoutRid(totalNum: Long,
                            unclustItems: Array[Representation],
                            patAry: Array[Pattern],
                            epsilon: Float):
  (Long, Array[(String, Long)], Long) = {
    val patternSet = ArrayBuffer.empty[Pattern]
    val violationSet = ArrayBuffer.empty[Representation]

    for (uRep <- unclustItems) {
      if (uRep.freq.toFloat / totalNum < epsilon) {
        violationSet += uRep
      } else {
        patternSet += new Pattern(uRep, 0)
      }
    }

    for (p <- patAry) {
      if (p.weight.toFloat / totalNum < epsilon) {
        violationSet ++= p.getReps
      } else {
        patternSet += p;
      }
    }

    (totalNum, patternSet.map(x => (x.getBaseStr, x.weight)).toArray, violationSet.map(_.freq).sum)
  }


  def splitPatVioWithoutRid2(totalNum: Long,
                             unclustItems: Array[Representation],
                             patAry: Array[Pattern],
                             epsilon: Float):
  (Long, Array[(String, Long)], Array[Representation]) = {
    /*
    Assessment outlier detection.
     */
    val patternSet = ArrayBuffer.empty[Pattern]
    val violationSet = ArrayBuffer.empty[Representation]

    for (uRep <- unclustItems) {
      if (uRep.freq.toFloat / totalNum < epsilon) {
        violationSet += uRep
      } else {
        patternSet += new Pattern(uRep, 0)
      }
    }

    for (p <- patAry) {
      if (p.weight.toFloat / totalNum < epsilon) {
        violationSet ++= p.getReps
      } else {
        patternSet += p;
      }
    }

    (totalNum, patternSet.map(x => (x.getBaseStr, x.weight)).toArray, violationSet.toArray)
  }


  /** Grouping with Rid, Used in Storage phase
    */
  def executeWithRidBundle(hreps: Array[HRepresentation], radius: Int, epsilon: Float, bitLen: Int, sketchLen: Int):
  (Long, Local, Array[HRepresentation], Array[LPattern]) = {
    val ballParts = ballPartitionWithRid(hreps, radius)
    val (rcdNum, hpats, hvios) = splitPatVioWithRid(ballParts._1, epsilon, ballParts._2, ballParts._3)
    val local = new Local(hpats, bitLen, sketchLen)
    val lpats = hpats.map(x => x.getLPattern())
    (rcdNum, local, hvios, lpats)
  }

  def ballPartitionWithRid(db: Array[HRepresentation], radius: Int):
  (Long, Array[HRepresentation], Array[HPattern]) = {
    val totalNum = db.map(_.freq).sum

    val items = ArrayBuffer.empty[HRepresentation];
    val data = db.sortWith(_.freq > _.freq);
    items ++= data;

    val patAry = new ArrayBuffer[HPattern]();
    val unclustItems = ArrayBuffer.empty[HRepresentation];

    do {
      val cl = items(0);
      items.remove(0);

      var isPivot = true;
      breakable(for (ce <- patAry) {
        if (Util.calL1Norm(cl.base, ce.base) <= 2 * radius) {
          isPivot = false;
          break();
        }
      })

      if (isPivot) {
        val newPat = new HPattern(cl, 0)
        val itemsLength = items.length

        for (it <- (0 until itemsLength).reverse) {
          val ct = items(it)
          if (Util.calL1Norm(cl.base, ct.base) <= radius) {
            newPat.mergeHrep(ct, radius);
            items.remove(it)
          }
        }

        val unclustItemsLength = unclustItems.length
        for (uit <- (0 until unclustItemsLength).reverse) {
          val uct = unclustItems(uit)
          if (Util.calL1Norm(cl.base, uct.base) <= radius) {
            newPat.mergeHrep(uct, radius);
            unclustItems.remove(uit)
          }
        }

        patAry += newPat;
      } else {
        unclustItems += cl
      }
    } while (!items.isEmpty)

    (totalNum, unclustItems.toArray, patAry.toArray)
  }

  def selectInitialPatternForViolation(hreps: Array[HRepresentation],
                                       radius: Int,
                                       epsilon: Float): Array[LPattern] = {
    val ballParts = ballPartitionWithRid(hreps, radius)
    val patVios = splitPatVioWithRid(ballParts._1, epsilon, ballParts._2, ballParts._3)
    val lpats = patVios._2.map(_.getLPatternWithoutWeight())
    lpats
  }

  def vioJoinSplit(hreps: Iterator[HRepresentation], lpats: Array[LPattern], radius: Int):
  Iterator[(Array[(Int, HPattern)], Array[HRepresentation])] = {
    val hpatsId = lpats.zipWithIndex.map(x => (x._2, x._1.toHPattern()))
    val vioLB = ArrayBuffer.empty[HRepresentation]

    while (hreps.hasNext) {
      val hrep = hreps.next()
      var isMerged = false

      breakable(for ((id, pat) <- hpatsId) {
        if (hpatsId(id)._2.mergeHrep(hrep, radius)) {
          isMerged = true;
          break();
        }
      })

      if (!isMerged) {
        vioLB += hrep
      }
    }

    Iterator((hpatsId, vioLB.toArray))
  }

  def splitPatVioWithRid(totalNum: Long,
                         epsilon: Float,
                         unclustItems: Array[HRepresentation],
                         patAry: Array[HPattern]):
  (Long, Array[HPattern], Array[HRepresentation]) = {
    val patternSet = ArrayBuffer.empty[HPattern]
    val violationSet = ArrayBuffer.empty[HRepresentation]

    for (uRep <- unclustItems) {
      if (uRep.freq.toFloat / totalNum < epsilon) {
        violationSet += uRep
      } else {
        patternSet += new HPattern(uRep, 0)
      }
    }

    for (p <- patAry) {
      if (p.weight.toFloat / totalNum < epsilon) {
        violationSet ++= p.getReps()
      } else {
        patternSet += p;
      }
    }

    (totalNum, patternSet.toArray, violationSet.toArray)
  }

  /** Public functions used for both cases
    */
  def calMetrics(subPatColVio: Array[(Long, Array[Long], Long)],
                 pat: Array[Long],
                 timeDiff: Long): CorEvaMetric = {
    val totalNbr = subPatColVio.map(_._1).sum
    val vioNbr = subPatColVio.map(_._3).sum
    val vrp = vioNbr.toFloat / totalNbr

    val patCol = subPatColVio.map(_._2)
    val deMetric = calDependency(patCol, pat, totalNbr - vioNbr)

    val colNbr = subPatColVio.length
    val patNbr = pat.length

    new CorEvaMetric(deMetric, vrp, totalNbr, colNbr, patNbr, timeDiff)
  }

  private[tscor] def calDependency(patcol: Array[Array[Long]],
                                   pat: Array[Long],
                                   rcdNum: Long): (Float, Float) = {
    val colPercent = patcol.map(_.sum.toFloat / rcdNum)
    val HMeta = calEntropy(colPercent)

    val patPercent = pat.map(_.toFloat / rcdNum)
    val HPat = calEntropy(patPercent)

    val patColPercent = patcol.flatten.map(_.toFloat / rcdNum)
    val HPatMeta = calEntropy(patColPercent)

    //    logError("HPatMeta %.4f, HMeta %.4f, HPat %.4f".format(HPatMeta, HMeta, HPat))
    //    logError("colPercent %s".format(colPercent.mkString(" \n ")))

    val afi_1 = 1 - (HPatMeta - HPat) / HMeta
    val afi_2 = 1 - (HPatMeta - HMeta) / HPat

    (afi_1, afi_2)
  }

  private[tscor] def calEntropy(data: Array[Float]): Float = {
    val entropy = data.map(p => -p * log10(p) / log10(2)).sum
    entropy.toFloat
  }

  private[tscor] def calEntropyOnePercent(percent: Float): Float = {
    (-percent * log10(percent) / log10(2)).toFloat
  }
}