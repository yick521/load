package com.zhugeio.etl.mergehdfs.service

import com.zhugeio.etl.kuduhdfs.KuduHdfsService
import com.zhugeio.etl.load.{LoadConfig, RealTimeLoadBatch}
import com.zhugeio.etl.mergehdfs.MergeHdfsService.{beginTime, logger, startTime}
import com.zhugeio.etl.mergehdfs.{Batch, MergeHdfsService, Task}
import com.zhugeio.etl.mergehdfs.dao.FrontDao
import com.zhugeio.etl.mergehdfs.service.TaskExecutors.{logger, processTasksOneTime, threadPoolSize}
import org.apache.log4j.Logger

import java.text.SimpleDateFormat
import java.util
import java.util.{Calendar, Comparator}
import java.util.concurrent.{Callable, Executors, Future, ThreadPoolExecutor}
import scala.collection.mutable.ArrayBuffer
import scala.collection.convert.decorateAsScala._
/**
  * Created by hanqi on 17-5-5.
  */
object MergeHdfsServiceSingle {
  val logger = Logger.getLogger(this.getClass)
  def process(todayBatch: String,appIds:String): Unit = {
    beginTime = startTime.format(System.currentTimeMillis())
    var times = 0
    val n = LoadConfig.getInt(LoadConfig.TRY_TIMES)
    while (times < n) {
      try {
        var batchStatus = FrontDao.getBatchStatus(todayBatch)

        if (batchStatus.isEmpty) {
          FrontDao.generateNewBatch(todayBatch, appIds)
          MergeHdfsService.initOneBatch(todayBatch, appIds)
          MergeHdfsService.executeBatch(todayBatch,appIds)
          logger.info("MergeHdfs batch status is 2 and exit.n")
        } else if (batchStatus.get == 0) {
          MergeHdfsService.initOneBatch(todayBatch, appIds)
          MergeHdfsService.executeBatch(todayBatch,appIds)
          logger.info("MergeHdfs batch status is 2 and exit.0")
          return
        } else if (batchStatus.get == 1) {
          MergeHdfsService.executeBatch(todayBatch,appIds)
          logger.info("MergeHdfs batch status is 2 and exit.1")
          return
        } else {
          logger.info("MergeHdfs batch status is 2 and exit.2")
          return
        }
      } catch {
        case e: Exception => {
          logger.error("MergeHdfsService:" + (times + 1), e)
          times = times + 1
          if (times == n) {
            throw new RuntimeException("MergeHdfsService has failed " + n + " times and exit.")
          }
          Thread.sleep(LoadConfig.getInt(LoadConfig.SLEEP_SECONDS) * 1000)
        }
      }
    }
  }



  def getSingleMergeBatchId(): String = {
    val dayId = new SimpleDateFormat("yyyyMMdd").format(System.currentTimeMillis)
    "day:merge:" + dayId
  }

  /**
    * 获取开始时间
    */
  def getStartMill(diffDay:Integer):String={
    var cal: Calendar = java.util.Calendar.getInstance()
    cal.setTimeInMillis(System.currentTimeMillis())
    cal.add(Calendar.DATE, diffDay)
    val timeFormat: SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd 00:00:00.000")
    timeFormat.format(cal.getTimeInMillis)

  }
}
