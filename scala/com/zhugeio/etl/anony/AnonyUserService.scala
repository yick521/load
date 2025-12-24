package com.zhugeio.etl.anony

import java.text.SimpleDateFormat

import com.zhugeio.etl.anony.dao.{FrontDao, ImpalaDao}
import com.zhugeio.etl.anony.service.TaskExecutors
import com.zhugeio.etl.load.RealTimeLoadBatch
import com.zhugeio.etl.load.LoadConfig
import org.apache.log4j.Logger

/**
  * Created by hanqi on 17-5-5.
  */
object AnonyUserService {

  val poolSize = LoadConfig.getInt(LoadConfig.ANONY_POOLSIZE)
  val logger = Logger.getLogger(this.getClass)

  def process(batch: RealTimeLoadBatch):Unit={

    FrontDao.createTables()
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
            logger.info("AnonyUserService generate a empty batch and return.")
            return
          }
          if(LoadConfig.getInt(LoadConfig.ANONY_OPEN) == 0){
            FrontDao.generateNotOpenBatch(batch.getBatchId)
            logger.info("AnonyUserService doesn't open and return.")
            return
          }
          FrontDao.generateAnonyBatch(batchId,appIds)
          initOneBatch(batchId,appIds)
          executeBatch(batchId,appIds)
          logger.info("AnonyUserService batch status is 2 and exit.n")
          return
        }else if(batchStatus.get == 0){
          initOneBatch(batchId,appIds)
          executeBatch(batchId,appIds)
          logger.info("AnonyUserService batch status is 2 and exit.0")
          return
        }else if(batchStatus.get == 1){
          executeBatch(batchId,appIds)
          logger.info("AnonyUserService batch status is 2 and exit.1")
          return
        }else{
          logger.info("AnonyUserService batch status is 2 and exit.2")
          return
        }
      }catch {
        case e:Exception => {
          logger.error("ExchangeService: ",e)
          times = times +1
          if(times == n){
            throw new RuntimeException("AnonyUserService has failed " + n + " times and exit.")
          }
          Thread.sleep(LoadConfig.getInt(LoadConfig.SLEEP_SECONDS) * 1000)
        }
      }
    }
  }

  def executeBatch(batchId:String,appIds:String):Unit={
    val unFinishedTasks = FrontDao.getUnfinishedTaskByBatch(batchId)

    if( unFinishedTasks.size == 0 ){
      if (FrontDao.isAllTaskFinished(batchId)) {
        FrontDao.updateBatchStatus(Batch.BATCH_SUCCESS, batchId)
        logger.info("execute batch success.")
      }
      return
    }

    TaskExecutors.processTasks(unFinishedTasks)

    if (FrontDao.isAllTaskFinished(batchId)) {
      FrontDao.updateBatchStatus(Batch.BATCH_SUCCESS, batchId)
      logger.info("execute batch success.")
    }
  }

  def initOneBatch(batchId:String,appIds:String):Unit={

    val beginTime = System.currentTimeMillis()
    val appIdItr= appIds.split(",").toIterator
    while(appIdItr.hasNext){
      val appId = appIdItr.next()
      val task = new Task
      task.setTaskId(batchId+"_"+appId)
      task.setBatchId(batchId)
      task.setAppId(appId.toInt)
      task.setStatus(Task.TASK_INIT)
      FrontDao.insertTask(task)

      val taskStep = new TaskStep
      taskStep.setTaskId(batchId+"_"+appId)
      taskStep.setBatchId(batchId)
      taskStep.setAppId(appId.toInt)
      taskStep.setStepNum(TaskStep.TASK_STEP_BEGIN)
      taskStep.setComment("step init")
      FrontDao.insertTaskStep(taskStep)
    }
    FrontDao.updateBatchStatus(Batch.BATCH_INIT_SUCCESS,batchId)
    logger.info("init batch finished. total time:"+(System.currentTimeMillis()-beginTime))
  }
}
