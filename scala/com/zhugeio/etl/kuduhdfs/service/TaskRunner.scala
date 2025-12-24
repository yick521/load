package com.zhugeio.etl.kuduhdfs.service

import org.apache.log4j.Logger
import com.zhugeio.etl.kuduhdfs.SubTask
import com.zhugeio.etl.kuduhdfs.dao.{FrontDao, ImpalaDao, KuduDao}
import com.zhugeio.etl.kuduhdfs.common.TableNameUtil
import com.zhugeio.etl.load.LoadConfig
/**
  * Created by hanqi on 17-2-28.
  */
object TaskRunner {

  val logger = Logger.getLogger(this.getClass);
  val delFlag = LoadConfig.getInt(LoadConfig.IS_DELETE_DATA)
  def runSubTask(subTask: SubTask): Unit = {
    if(FrontDao.isSubTaskFinish(subTask.getSubTaskId)){
      logger.info("sub task already finished:"+subTask.getSubTaskId);
      return;
    }

    val unFinishedPartition = FrontDao.getUnfinishedPartition(subTask.getSubTaskId)
    val partitionArr = unFinishedPartition.split(",")
    val beginPartition = partitionArr(0)
    val endPartition = partitionArr(partitionArr.length-1)
    handleDB(subTask,beginPartition,endPartition,delFlag == 1)
    FrontDao.updateSubTaskStatusFinished(subTask.getSubTaskId)
  }

  def handleDB(subTask:SubTask,beginPartition:String,endPartition:String,deleFlag:Boolean):Unit={
    val appId = subTask.getAppId
    val kuduBaseName = subTask.getTableName
    val kuduTable = FrontDao.getOldName(kuduBaseName)
    val tableType = TableNameUtil.getTableType(subTask.getTableName)
    val beginMills = System.currentTimeMillis();

    tableType match {
      case TableNameUtil.KUDU_B_USER_EVENT_ALL => {
        FrontDao.updateSubTaskBegin(subTask.getSubTaskId)
        ImpalaDao.handleEventAll(kuduTable, subTask.getTableName.replace("kudu","hdfs"),subTask.getStatus == SubTask.SUB_TASK_BEGIN,beginPartition,endPartition,deleFlag)
      };
      case TableNameUtil.KUDU_B_USER_EVENT_ATTR => {
        FrontDao.updateSubTaskBegin(subTask.getSubTaskId)
        ImpalaDao.handleEventAttr(kuduTable,subTask.getTableName.replace("kudu","hdfs"), subTask.getStatus == SubTask.SUB_TASK_BEGIN,beginPartition,endPartition,deleFlag)
      };
    }
    logger.info("handle :" + subTask.getTaskId + "," + (System.currentTimeMillis - beginMills))
  }
}
