package com.zhugeio.etl.load.service

import java.text.SimpleDateFormat
import java.util.{Calendar, Date}

import com.zhugeio.etl.anony.AnonyUserService
import com.zhugeio.etl.load.{LoadConfig, RealTimeLoadBatch}
import com.zhugeio.etl.load.dao.FrontDao
import com.zhugeio.etl.mergehdfs.dao.ImpalaDao
import com.zhugeio.etl.exchange.service.ExchangeService
import com.zhugeio.etl.kudubackup.KuduBackupService
import com.zhugeio.etl.kuduhdfs.KuduHdfsService
import com.zhugeio.etl.mergehdfs.MergeHdfsService
import org.apache.log4j.Logger

/**
  * Created by hanqi on 18-8-1.
  */

object LoadService {

  val logger = Logger.getLogger(this.getClass)
  val loadEventAll=LoadConfig.getProp(LoadConfig.LOAD_EVENT_ALL,"true")
  def process(): Unit = {
    FrontDao.createTable()
    logger.info("Beginning to handle load ...")
    while (true) {
      val batchId = getBatchId()
      if (!isPreviousBatchFinished(batchId)) { //先判断之前的batch是否完成，如果未完成则先完成之前的batch。
        val unFinishedBatch = FrontDao.getLastUnFinishedBatchId()
        if (unFinishedBatch != null) {
          handleLoad(unFinishedBatch)
          FrontDao.updateBatchStatus(unFinishedBatch.getBatchId, RealTimeLoadBatch.FINISHED)
        }
      }
      val todayBatch = FrontDao.getTodayBatch(batchId)
      if (todayBatch == null) {
        val list = FrontDao.getAppIds(LoadConfig.getProp(LoadConfig.APPIDS_SQL))
        val batch = new RealTimeLoadBatch
        batch.setBatchId(batchId)
        batch.setStatus(RealTimeLoadBatch.INIT)
        if (list.isEmpty)
          batch.setAppIds("-1")
        else {
          val appIds = list.mkString(",")
          batch.setAppIds(appIds)
        }
        FrontDao.generateNewBatch(batch)
        handleLoad(batch)
        FrontDao.updateBatchStatus(batch.getBatchId, RealTimeLoadBatch.FINISHED)
        sleepUntilTomorrow(batchId)
      }
      else if (todayBatch.getStatus() == 0) {
        handleLoad(todayBatch)
        FrontDao.updateBatchStatus(todayBatch.getBatchId, RealTimeLoadBatch.FINISHED)
        sleepUntilTomorrow(batchId)
      }
      else if (todayBatch.getStatus() == 1)
        sleepUntilTomorrow(batchId)
    }
  }

  def getBatchId(): String = {
    val dayId = new SimpleDateFormat("yyyyMMdd").format(System.currentTimeMillis)
    "day:" + dayId
  }

  @throws[RuntimeException]
  def isPreviousBatchFinished(todayBatchId: String): Boolean = {
    val num = FrontDao.getPreviousUnfinishedBatchNum(todayBatchId)
    if (num == 0) true
    else if (num == 1) false
    else throw new RuntimeException("There should be no more than one unfinished batchs.")
  }

  def sleepUntilTomorrow(batchId: String) {
    logger.info("today's batch has finished, the process will be sleeping.")
    //初始化值
    val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
    val sdf1 = new SimpleDateFormat("yyyy-MM-dd " + LoadConfig.getProp(LoadConfig.BEGIN_TIME))
    //比较时间
    val sleepMills = sleepTime(batchId, sdf, sdf1)
    if (sleepMills >= 0) {
      logger.info("Sleeping total seconds is:" + (sleepMills / 1000))
      logger.info("Sleeping zzz ")
//      Thread.sleep(sleepMills)
      logger.info("60 * 1000 ")
      Thread.sleep(60 * 1000)
    } else {
      logger.info("-----------------------------------------------------")
      logger.info("load 跨天请管理员查看")
    }
  }

  def handleLoad(batch: RealTimeLoadBatch) { //各部分只负责完成对应参数对应的batch。
    KuduBackupService.process(batch)
    ExchangeService.process(batch)
    AnonyUserService.process(batch)
    KuduHdfsService.process(batch)
    val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
    val sdf1 = new SimpleDateFormat("yyyy-MM-dd " + LoadConfig.getProp(LoadConfig.MERGEHDFS_DEADLINE))
    if (sleepTime(batch.getBatchId, sdf, sdf1) >= 0) {
      MergeHdfsService.process(batch)
    }
  }

  def sleepTime(batchId: String, sdf: SimpleDateFormat, sdf1: SimpleDateFormat) = {
    //获取开始时间
    val begin = FrontDao.getCreateTime(batchId)
    logger.info("Sleeping begin time is:" + sdf.format(begin))
    //获取结束时间
    val c = Calendar.getInstance
    c.setTime(begin)
    c.add(Calendar.DAY_OF_MONTH, 1)
    val tomorrow = c.getTime
    val end = sdf1.format(tomorrow)
    val endDate = sdf.parse(end)
    logger.info("Sleeping end time is:" + end)
    //获取今天时间
    c.setTime(new Date())
    val nowDate = c.getTime
    logger.info("Sleeping now time is:" + sdf.format(new Date()))
    //比较时间
    endDate.getTime - nowDate.getTime
  }
}
