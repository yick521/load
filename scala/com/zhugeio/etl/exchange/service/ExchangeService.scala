package com.zhugeio.etl.exchange.service

import java.text.SimpleDateFormat
import com.zhugeio.etl.load.{LoadConfig, RealTimeLoadBatch}
import com.zhugeio.etl.exchange.dao.{FrontDao, ImpalaDao}
import com.zhugeio.etl.exchange.{Batch, KuduExchange, Task}
import com.zhugeio.etl.kuduhdfs.common.TableNameUtil
import org.apache.log4j.Logger

import scala.collection.convert.decorateAsJava._

/**
  * Created by hanqi on 18-8-1.
  */
object ExchangeService {

  val logger = Logger.getLogger(this.getClass)

  def process(batch: RealTimeLoadBatch): Unit = {

    var times = 0
    val n = LoadConfig.getInt(LoadConfig.TRY_TIMES)
    while (times < n) {
      try {
        val batchId = batch.getBatchId()
        val appIds = batch.getAppIds()
        val batchStatus = FrontDao.getBatchStatus(batchId)

        if (batchStatus.isEmpty) {
          if (batch.getAppIds() == "-1") {
            FrontDao.generateEmptyBatch(batch.getBatchId)
            logger.info("ExchangeService generate a empty batch and return.")
            return
          }
          FrontDao.generateKUDUExchange(batchId)
          initBatch(batchId, appIds)
          executeTasks(batchId, appIds)
          logger.info("Exchange batch status is 2 and exit.n")
          return
        } else if (batchStatus.get == 0) {
          initBatch(batchId, appIds)
          executeTasks(batchId, appIds)
          logger.info("Exchange batch status is 2 and exit.0")
          return
        } else if (batchStatus.get == 1) {
          executeTasks(batchId, appIds)
          logger.info("Exchange batch status is 2 and exit.1")
          return
        } else {
          logger.info("Exchange batch status is 2 and exit.2")
          return
        }
      } catch {
        case e: Exception => {
          logger.error("ExchangeService: ", e)
          times = times + 1
          if (times == n) {
            throw new RuntimeException("ExchangeService has failed " + n + " times and exit.")
          }
          Thread.sleep(LoadConfig.getInt(LoadConfig.SLEEP_SECONDS) * 1000)
        }
      }
    }

  }

  def initBatch(batchId: String, appIds: String): Unit = {
    val appIdsList = appIds.split(",").toList.map(s => Integer.valueOf(s)).asJava
    val taskInfoList = FrontDao.getAllUnInitKUDUExchangeTaskInfo(appIdsList, batchId)
    taskInfoList.foreach(taskInfo => {
      val task = new Task
      task.setTaskId(batchId + "_" + taskInfo.getBaseName)
      task.setBatchId(batchId)
      task.setAppId(taskInfo.getAppId)
      task.setBaseName(taskInfo.getBaseName)
      task.setBeginName(taskInfo.getCurrentName)
      FrontDao.insertTask(task)
    })
    FrontDao.updateBatchStatus(Batch.BATCH_INIT_SUCCESS, batchId)
    logger.info("init end.")
  }

  def executeTasks(batchId: String, appIds: String): Unit = {
    val taskInfoList = FrontDao.getUnFinishedTaskInfo(batchId)
    taskInfoList.foreach(taskInfo => {
      val currentName = taskInfo.getCurrentName
      val oldName = taskInfo.getOldName
      val baseName = taskInfo.getBaseName
      val recordNum = ImpalaDao.getRecordNum(oldName)
      if (recordNum == 0) {
        FrontDao.updateKuduExchangeTableName(currentName, oldName, baseName)
        FrontDao.updateTask(oldName, Task.TASK_SUCCESS, baseName, batchId)
      } else {
        val recordNum = ImpalaDao.getRecordNum(currentName)
        if (recordNum == 0) {
          FrontDao.updateKuduExchangeTableName(oldName, currentName, baseName)
          FrontDao.updateTask(currentName, Task.TASK_SUCCESS, baseName, batchId)
        } else {
          //如果两个表都有数据 将旧表数据进行备份
          if (oldName.startsWith("kudu_b_user_event_all_")) {
            val bakName = oldName + "_" + getBatchId
            ImpalaDao.createEventAll(bakName)
            ImpalaDao.isSuccessAll(bakName)
            ImpalaDao.insert(bakName, oldName)
            ImpalaDao.deleteTable(oldName)
          } else if (oldName.startsWith("kudu_b_user_event_attr_")) {
            val bakName = oldName + "_" + getBatchId
            ImpalaDao.createEventAttr(bakName)
            ImpalaDao.isSuccessAttr(bakName)
            ImpalaDao.insert(bakName, oldName)
            ImpalaDao.deleteTable(oldName)
          }
          FrontDao.updateKuduExchangeTableName(currentName, oldName, baseName)
          FrontDao.updateTask(oldName, Task.TASK_SUCCESS, baseName, batchId)
          logger.info("Both kudu tables have data and can't finish kudu exchange normally:" + baseName)
        }
      }
    })

    if (FrontDao.isAllTaskFinished(batchId)) {
      FrontDao.updateBatchStatus(Batch.BATCH_SUCCESS, batchId)
      logger.info("execute batch success.")
    }

  }


  def getBatchId(): String = {
    val dayId = new SimpleDateFormat("yyyyMMdd").format(System.currentTimeMillis)
    dayId
  }

}
