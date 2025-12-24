package com.zhugeio.etl.mergehdfs

import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.util.concurrent._
import com.zhugeio.etl.load.LoadConfig
import com.zhugeio.etl.load.RealTimeLoadBatch
import com.zhugeio.etl.load.service.LoadService
import com.zhugeio.etl.mergehdfs.dao.FrontDao
import com.zhugeio.etl.mergehdfs.service.{HdfsFileScaner, TaskExecutors}
import org.apache.log4j.Logger

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

/**
  * Created by hanqi on 17-5-5.
  */
object MergeHdfsService {

  val poolSize = LoadConfig.getInt(LoadConfig.MERGEHDFS_POOLSIZE)
  val numPiece = LoadConfig.getInt(LoadConfig.MERGEHDFS_NUMBER_PIECE)
  val location = if (LoadConfig.getProp(LoadConfig.LOCATION).endsWith("/")) {
    LoadConfig.getProp(LoadConfig.LOCATION)
  } else {
    LoadConfig.getProp(LoadConfig.LOCATION) + "/"
  }
  val logger = Logger.getLogger(this.getClass)
  val startTime = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
  var beginTime: String = null;
  val deadLine = LoadConfig.getProp(LoadConfig.MERGEHDFS_DEADLINE).trim
  val exeMinute = LoadConfig.getInt(LoadConfig.MERGEHDFS_EXEMINUTE)

  def process(batch: RealTimeLoadBatch): Unit = {

    beginTime = startTime.format(System.currentTimeMillis())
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
            logger.info("MergeHdfsService generate a empty batch and return.")
            return
          }
          if (isExpireTime()) {
            logger.warn("time out and not execute merge hdfs procedure.")
            FrontDao.insertEmptyBatch(batchId)
            return
          } else {
            FrontDao.generateNewBatch(batchId, appIds)
            initOneBatch(batchId, appIds)
            executeBatch(batchId, appIds)
            logger.info("MergeHdfs batch status is 2 and exit.n")
            return
          }
        } else if (batchStatus.get == 0) {
          initOneBatch(batchId, appIds)
          executeBatch(batchId, appIds)
          logger.info("MergeHdfs batch status is 2 and exit.0")
          return
        } else if (batchStatus.get == 1) {
          executeBatch(batchId, appIds)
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

  def executeBatch(batchId: String, appIds: String): Unit = {
    val unFinishedTasks = FrontDao.getUnfinishedTaskByBatch(batchId)

    if (unFinishedTasks.size == 0) {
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

  def initOneBatch(batchId: String, appIds: String): Unit = {
    var appIdTableNameMap = new mutable.HashMap[Integer, collection.mutable.ArrayBuffer[String]]
    val appIdsList = appIds.split(",").toList.map(s => Integer.valueOf(s))
    appIdsList.foreach(appId => {
      appIdTableNameMap += (appId -> new collection.mutable.ArrayBuffer[String])
      val tableList = appIdTableNameMap.get(appId).get
      if("true".equals(LoadService.loadEventAll)){
        tableList += "hdfs_b_user_event_all_" + appId
      }
      tableList += "hdfs_b_user_event_attr_" + appId
    })
    initConcurrent(batchId, appIdTableNameMap)
    logger.info("init batch finished.")
  }

  def initConcurrent(batchId: String, appIdTableNameMap: mutable.Map[Integer, collection.mutable.ArrayBuffer[String]]): Unit = {
    val executorService = Executors.newFixedThreadPool(poolSize).asInstanceOf[ThreadPoolExecutor]
    val futures = new ArrayBuffer[Future[Object]]()

    appIdTableNameMap.foreach(kv => {
      val appId = kv._1
      val tableNames = kv._2
      tableNames.foreach(tableName => {
        val callable = new Callable[Object] {
          override def call(): Object = {
            generateTaskByTableName(batchId, appId, tableName)
            null
          }
        }
        futures += executorService.submit(callable)
      })
    })

    var fail = false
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
    val tableDir = location + tableName

    if (tableDir.contains("hdfs_b_user_event_all")) {
      HdfsFileScaner.listDirs(tableDir).foreach(ywDir => {
        if (ywDir.matches("^(([\\S])+)(yw=\\d+)$")) {
          val pieceNum = HdfsFileScaner.listlittleFiles(ywDir).size
          if (pieceNum >= numPiece) {
            val elems = ywDir.split("/")
            val partition = elems(elems.length - 1).split("=")(1)

            val task = new Task
            task.setAppId(appId)
            task.setBatchId(batchId)
            task.setTableName(tableName)
            task.setPieceNumber(pieceNum)
            task.setTaskId(batchId + "_" + tableName + "_" + partition)
            task.setImpalaPartition(partition)
            FrontDao.insertTask(task)
          }
        }
      })
    } else if (tableDir.contains("hdfs_b_user_event_attr")) {
      HdfsFileScaner.listDirs(tableDir).foreach(partitionDir => {
        HdfsFileScaner.listDirs(partitionDir).foreach(ywDir => {
          if (ywDir.matches("^(([\\S])+)(eid=\\d+/)(yw=\\d+)$")) {
            val pieceNum = HdfsFileScaner.listlittleFiles(ywDir).size
            if (pieceNum >= numPiece) {
              val elems = ywDir.split("/")
              val partition = elems(elems.length - 2).split("=")(1) + "_" + elems(elems.length - 1).split("=")(1)

              val task = new Task
              task.setAppId(appId)
              task.setBatchId(batchId)
              task.setTableName(tableName)
              task.setPieceNumber(pieceNum)
              task.setTaskId(batchId + "_" + tableName + "_" + partition)
              task.setImpalaPartition(partition)
              FrontDao.insertTask(task)
            }
          }
        })
      })
    } else {
      throw new RuntimeException("table name is invalid:" + tableDir)
    }
  }

  def isExpireTime(): Boolean = {
    val nowLong = System.currentTimeMillis()
    val nowTimeStamps = new Timestamp(nowLong)
    val deadLineFormat = new SimpleDateFormat("yyyy-MM-dd " + deadLine)
    val deadLineTime = deadLineFormat.format(nowLong)
    val beginTime = MergeHdfsService.beginTime
    val allExeTimeLine = Timestamp.valueOf(beginTime).getTime + exeMinute * 60 * 1000

    if ((nowTimeStamps.after(Timestamp.valueOf(deadLineTime))) || (nowTimeStamps.after(new Timestamp(allExeTimeLine)))) {
      true
    } else {
      false
    }
  }
}
