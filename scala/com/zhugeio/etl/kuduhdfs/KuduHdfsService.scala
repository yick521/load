package com.zhugeio.etl.kuduhdfs

import java.util.concurrent._
import com.zhugeio.etl.kuduhdfs.common.TableNameUtil
import com.zhugeio.etl.kuduhdfs.dao.{FrontDao, ImpalaDao, KuduDao}
import com.zhugeio.etl.kuduhdfs.service.TaskExecutors
import com.zhugeio.etl.load.service.LoadService
import com.zhugeio.etl.load.{LoadConfig, RealTimeLoadBatch}
import javafx.css.FontCssMetaData
import org.apache.log4j.Logger

import java.util.Calendar
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.collection.convert.decorateAsJava._
import scala.collection.convert.decorateAsScala._

/**
  * Created by hanqi on 17-5-5.
  */
object KuduHdfsService {

  val impalaDB = LoadConfig.getProp(LoadConfig.IMPALA_DB)
  val initPoolSize = LoadConfig.getInt(LoadConfig.KUDUHDFS_INITPOOLSIZE)
  val partitionBatchNum = LoadConfig.getInt(LoadConfig.KUDUHDFS_PARTITION_BATCH_NUM)
  var isDropKuduTable = LoadConfig.getInt(LoadConfig.DROP_KUDU_TABLE)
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
            logger.info("KuduHdfsService generate a empty batch and return.")
            return
          }
          FrontDao.generateKuduHdfs(batchId, appIds)
          initBatch(batchId, appIds)
          executeBatch(batchId, appIds)
          logger.info("KuduHdfsService batch status is 2 and exit.n")
          return
        } else if (batchStatus.get == 0) {
          initBatch(batchId, appIds)
          executeBatch(batchId, appIds)
          logger.info("KuduHdfsService batch status is 2 and exit.0")
          return
        } else if (batchStatus.get == 1) {
          executeBatch(batchId, appIds)
          logger.info("KuduHdfsService batch status is 2 and exit.1")
          return
        } else {
          logger.info("KuduHdfsService batch status is 2 and exit.2")
          return
        }
      } catch {
        case e: Exception => {
          logger.error("KuduHdfsService:" + (times + 1), e)
          times = times + 1
          if (times == n) {
            throw new RuntimeException("KuduHdfsService has failed " + n + " times and exit.")
          }
          Thread.sleep(LoadConfig.getInt(LoadConfig.SLEEP_SECONDS) * 1000)
        }
      }
    }
  }

  def executeBatch(batchId: String, appIds: String): Unit = {
    val unFinishedSubTasks = FrontDao.getUnfinishedSubTaskByBatch(batchId)
//    val i = Calendar.getInstance().get(Calendar.DAY_OF_WEEK)
//    if (i == 7 || i == 1) {
//      isDropKuduTable = 1
//    }
    if (unFinishedSubTasks.isEmpty) {
      rebuildTables(batchId, appIds, isDropKuduTable == 1)
      if (FrontDao.isAllTaskFinished(batchId)) {
        FrontDao.updateBatchStatus(Batch.BATCH_SUCCESS, batchId)
        logger.info("execute batch success.")
      }
      return
    }

    TaskExecutors.processSubTasks(unFinishedSubTasks)
    rebuildTables(batchId, appIds, isDropKuduTable == 1)
    if (FrontDao.isAllTaskFinished(batchId)) {
      FrontDao.updateBatchStatus(Batch.BATCH_SUCCESS, batchId)
      logger.info("execute batch success.")
    }
  }

  def initBatch(batchId: String, appIds: String): Unit = {
    var appIdTableNameMap = new mutable.HashMap[Integer, collection.mutable.ArrayBuffer[String]]
    val appIdsList = appIds.split(",").toList.map(s => Integer.valueOf(s))
    appIdsList.foreach(appId => {
      appIdTableNameMap += (appId -> new collection.mutable.ArrayBuffer[String])
      val tableList = appIdTableNameMap.get(appId).get
      if("true".equals(LoadService.loadEventAll)){
        tableList += "kudu_b_user_event_all_" + appId
      }
      tableList += "kudu_b_user_event_attr_" + appId
    })
    initConcurrent(batchId, appIdTableNameMap)
    logger.info("Init KuduHdfsService batch finished.")
  }

  def initConcurrent(batchId: String, appIdTableNameMap: mutable.Map[Integer, collection.mutable.ArrayBuffer[String]]): Unit = {
    val executorService = Executors.newFixedThreadPool(initPoolSize).asInstanceOf[ThreadPoolExecutor]
    val futures = new ArrayBuffer[Future[Object]]()

    appIdTableNameMap.foreach(kv => {
      val appId = kv._1
      val tableNames = kv._2
      tableNames.foreach(tableName => {
        val callable = new Callable[Object] {
          override def call(): Object = {
            generateTaskByTableName(batchId, appId, tableName)
            initTaskByTaskId(batchId, appId, tableName)
            return null;
          }
        }
        futures += executorService.submit(callable)
      })
    })

    var fail = false;
    futures.foreach(future => {
      try {
        future.get()
      } catch {
        case e: Exception => {
          logger.error("init exception:", e)
          fail = true
        }
      }
    })
    executorService.shutdownNow()
    if (fail) {
      throw new RuntimeException("init fail");
    }
    FrontDao.updateBatchStatus(Batch.BATCH_INIT_SUCCESS, batchId)
  }

  def generateTaskByTableName(batchId: String, appId: Integer, tableName: String): Unit = {
    val task = new Task
    task.setAppId(appId)
    task.setBatchId(batchId)
    task.setTableName(tableName)
    task.setTaskId(batchId + "_" + tableName)
    FrontDao.insertTask(task)
  }

  def initTaskByTaskId(batchId: String, appId: Integer, tableName: String): Unit = {
    val tableType = TableNameUtil.getTableType(tableName)
    val kuduTableName = FrontDao.getOldName(tableName)
    val taskId = batchId + "_" + tableName
    tableType match {
      case TableNameUtil.KUDU_B_USER_EVENT_ALL => {
        val ywList = ImpalaDao.getYWs(kuduTableName)
        if (ywList.size == 0) {
          val subTaskId = taskId + "--1"
          FrontDao.insertEmptySubTask(subTaskId, taskId, batchId, appId, tableName, "-1");
          FrontDao.updateTaskSuccess(taskId)
        } else {
          generateSubTask(taskId, batchId, appId, tableName, ywList)
        }
      };
      case TableNameUtil.KUDU_B_USER_EVENT_ATTR => {
        val eidList = ImpalaDao.getEidYWs(kuduTableName)
        if (eidList.size == 0) {
          val subTaskId = taskId + "--1"
          FrontDao.insertEmptySubTask(subTaskId, taskId, batchId, appId, tableName, "-1");
          FrontDao.updateTaskSuccess(taskId)
        } else {
          generateSubTask(taskId, batchId, appId, tableName, eidList)
        }
      };
    }
  }

  def generateSubTask(taskId: String, batchId: String, appId: Integer, tableName: String, list: mutable.Buffer[Object]): Unit = {
    val listStr = list.map(element => element.toString).asJava
    val listStrSize = listStr.size()
    val batchNum = listStrSize / partitionBatchNum

    for (i <- 0 to batchNum - 1) {
      val batchBegin = i * partitionBatchNum
      val batchEnd = (i + 1) * partitionBatchNum - 1
      val subTaskId = taskId + "-" + listStr.get(batchBegin) + "_" + listStr.get(batchEnd)
      val subListStr = listStr.subList(batchBegin, batchEnd + 1).asScala.mkString(",")
      FrontDao.insertSubTask(subTaskId, taskId, batchId, appId, tableName, subListStr)
    }

    val lastBatchBegin = batchNum * partitionBatchNum
    if (lastBatchBegin != listStrSize) {
      val lastSubTaskId = taskId + "-" + listStr.get(lastBatchBegin) + "_" + listStr.get(listStrSize - 1)
      val lastSubListStr = listStr.subList(lastBatchBegin, listStrSize).asScala.mkString(",")
      FrontDao.insertSubTask(lastSubTaskId, taskId, batchId, appId, tableName, lastSubListStr)
    }

    FrontDao.updateTaskSubInit(taskId)
  }

  def rebuildTables(batchId: String, appIds: String, isRebuildKuduTable: Boolean): Unit = {
    checkAndUpdateTaskStatus(batchId)
    val tasks = FrontDao.getUnRebuildKuduTableTasks(batchId)
    tasks.foreach(t => {
      rebuildTable(t, isRebuildKuduTable)
    })
  }

  def checkAndUpdateTaskStatus(batchId: String): Unit = {
    if (FrontDao.isAllSubTaskFinished(batchId)) {
      FrontDao.updateTaskBeginRebuild(batchId)
    } else {
      throw new RuntimeException("KuduHdfsService.checkAndUpdateTaskStatus does not appear")
    }
  }

  def rebuildTable(task: Task, isRebuildKuduTable: Boolean): Unit = {
    val kuduBaseName = task.getTableName
    val kuduTable = FrontDao.getOldName(kuduBaseName)
    val tableType = TableNameUtil.getTableType(task.getTableName)
    val beginMills = System.currentTimeMillis();

    if (isRebuildKuduTable) {
      tableType match {
        case TableNameUtil.KUDU_B_USER_EVENT_ALL => {
          ImpalaDao.dropTable(kuduTable)
          KuduDao.dropTable(impalaDB + "." + kuduTable)
          Thread.sleep(LoadConfig.getInt(LoadConfig.REBUILD_INTERVAL) * 1000)
          ImpalaDao.createEventAll(kuduTable)
        };
        case TableNameUtil.KUDU_B_USER_EVENT_ATTR => {
          ImpalaDao.dropTable(kuduTable)
          KuduDao.dropTable(impalaDB + "." + kuduTable)
          Thread.sleep(LoadConfig.getInt(LoadConfig.REBUILD_INTERVAL) * 1000)
          ImpalaDao.createEventAttr(kuduTable)
        };
      }

      FrontDao.updateTaskSuccess(task.getTaskId())

    } else {
      FrontDao.updateTaskSuccess(task.getTaskId())
    }
    logger.info("rebuild :" + task.getTaskId + "," + (System.currentTimeMillis - beginMills))
  }
}