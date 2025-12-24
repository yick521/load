package com.zhugeio.etl.kudubackup

import com.zhugeio.etl.load.{LoadConfig, RealTimeLoadBatch}
import com.zhugeio.etl.kudubackup.dao.FrontDao
import com.zhugeio.etl.kudubackup.service.{TaskExecutors}
import org.apache.log4j.Logger
import scala.collection.convert.decorateAsJava._

/**
  * Created by hanqi on 17-5-5.
  */
object KuduBackupService {

  val logger = Logger.getLogger(this.getClass)

  def process(batch: RealTimeLoadBatch):Unit={

    var times = 0
    val n = LoadConfig.getInt(LoadConfig.TRY_TIMES)
    while(times < n){
      try{
        val batchId = batch.getBatchId()
        val appIds = batch.getAppIds()
        val batchStatus = FrontDao.getBatchStatus(batchId)

        if(batchStatus.isEmpty){
          if(batch.getAppIds() == "-1"){
            FrontDao.generateEmptyBatch(batch.getBatchId)
            logger.info("KuduBackupService generate a empty batch and return.")
            return
          }
          if(LoadConfig.getInt(LoadConfig.KUDUBACKUP_OPEN) == 0){
            FrontDao.generateNotOpenBatch(batch.getBatchId)
            logger.info("KuduBackupService doesn't open and return.")
            return
          }
          FrontDao.generateNewBatch(batchId,appIds)
          initBatch(batchId,appIds)
          executeTasks(batchId,appIds)
          logger.info("KuduBackup batch status is 2 and exit.n")
          return
        }else if(batchStatus.get == 0){
          initBatch(batchId,appIds)
          executeTasks(batchId,appIds)
          logger.info("KuduBackup batch status is 2 and exit.0")
          return
        }else if(batchStatus.get == 1){
          executeTasks(batchId,appIds)
          logger.info("KuduBackup batch status is 2 and exit.1")
          return
        }else{
          logger.info("KuduBackup batch status is 2 and exit.2")
          return
        }
      }catch {
        case e:Exception => {
          logger.error("KuduBackupService: ",e)
          times = times +1
          if(times == n){
            throw new RuntimeException("KuduBackupService has failed " + n + " times and exit.")
          }
          Thread.sleep(LoadConfig.getInt(LoadConfig.SLEEP_SECONDS) * 1000)
        }
      }
    }

  }

  def initBatch(batchId:String,appIds:String):Unit={
    val appIdsList = appIds.split(",").toList.map(s => Integer.valueOf(s))
    val tns = LoadConfig.getProp(LoadConfig.BACKUP_TABLE_NAME).split(",").toList
    appIdsList.foreach(appId => {
      tns.foreach(tn => {
        val task = new Task
        task.setTaskId(batchId+"_"+tn+"_"+appId)
        task.setBatchId(batchId)
        task.setAppId(appId)
        task.setTableName(tn+"_"+appId)
        task.setStatus(Task.TASK_INIT)
        FrontDao.insertTask(task)
      })
    })
    FrontDao.updateBatchStatus(Batch.BATCH_INIT_SUCCESS,batchId)
    logger.info("init end.")
  }

  def executeTasks(batchId:String,appIds:String):Unit={
    val unFinishedTasks = FrontDao.getUnfinishedTaskByBatch(batchId)

    if (unFinishedTasks.isEmpty) {
      FrontDao.updateBatchStatus(Batch.BATCH_SUCCESS, batchId)
      logger.info("all tasks are finished.")
      return
    }

    TaskExecutors.processTasks(unFinishedTasks)

    if (FrontDao.isAllTaskFinished(batchId)) {
      FrontDao.updateBatchStatus(Batch.BATCH_SUCCESS, batchId)
      logger.info("execute batch success.")
    }

  }
}
