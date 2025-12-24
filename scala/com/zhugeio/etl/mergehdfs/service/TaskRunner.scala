package com.zhugeio.etl.mergehdfs.service

import java.sql.Timestamp
import java.text.SimpleDateFormat
import com.zhugeio.etl.mergehdfs.MergeHdfsService
import org.apache.log4j.Logger
import com.zhugeio.etl.mergehdfs.{Batch, Task}
import com.zhugeio.etl.load.LoadConfig
import com.zhugeio.etl.mergehdfs.dao.{FrontDao, ImpalaDao}

/**
  * Created by hanqi on 17-2-28.
  */
object TaskRunner {

  val logger = Logger.getLogger(this.getClass);
  val deadLine = LoadConfig.getProp(LoadConfig.MERGEHDFS_DEADLINE).trim
  val exeMinute = LoadConfig.getInt(LoadConfig.MERGEHDFS_EXEMINUTE)


  def runTask(task: Task): Unit = {

    val nowLong = System.currentTimeMillis()
    val nowTimeStamps = new Timestamp(nowLong)
    val deadLineFormat = new SimpleDateFormat("yyyy-MM-dd " + deadLine)
    val deadLineTime = deadLineFormat.format(nowLong)
    val beginTime = MergeHdfsService.beginTime
    val allExeTimeLine = Timestamp.valueOf(beginTime).getTime + exeMinute * 60 * 1000

    if ((nowTimeStamps.after(Timestamp.valueOf(deadLineTime))) || (nowTimeStamps.after(new Timestamp(allExeTimeLine)))) {
      logger.warn("time out and not execute this task.")
      FrontDao.updateTaskStatus(Task.TASK_TIMEOUT, task.getTaskId)
      return
    }

    val tableName = task.getTableName;
    val partition = task.getImpalaPartition

    createTmpTable(tableName, partition)
    moveDataToTmpTable(tableName, partition)
    mergeData(tableName, partition)
    delTmpTable(tableName, partition)
    FrontDao.updateTaskStatus(Task.TASK_SUCCESS, task.getTaskId)
  }

  def createTmpTable(tableName: String, partition: String): Unit = {
    ImpalaDao.createTmpTable(tableName, partition)
  }

  def moveDataToTmpTable(tableName: String, partition: String): Unit = {
    if (tableName.contains("hdfs_b_user_event_all")) {
      ImpalaDao.moveDataToTmpTableAll(tableName, partition)
    } else if (tableName.contains("hdfs_b_user_event_attr")) {
      ImpalaDao.moveDataToTmpTableAttr(tableName, partition)
    } else {
      throw new RuntimeException("hdfs table name is invalid:" + tableName)
    }

  }

  def mergeData(tableName: String, partition: String): Unit = {
    if (tableName.contains("hdfs_b_user_event_all")) {
      ImpalaDao.mergeDataAll(tableName, partition)
    } else if (tableName.contains("hdfs_b_user_event_attr")) {
      ImpalaDao.mergeDataAttr(tableName, partition)
    } else {
      throw new RuntimeException("hdfs table name is invalid:" + tableName)
    }

  }

  def delTmpTable(tableName: String, partition: String): Unit = {
    val tmpTable = "mtmp_" + tableName + "_" + partition
    ImpalaDao.dropTable(tmpTable)
  }
}
