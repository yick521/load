package com.zhugeio.etl.mergehdfs.dao

import java.sql.Timestamp
import java.util
import com.zhugeio.etl.load.commons.Datasource
import com.zhugeio.etl.mergehdfs.{Batch, Task}
import org.apache.commons.lang3.StringUtils
import org.springframework.jdbc.core.BeanPropertyRowMapper
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate
import org.springframework.jdbc.core.support.JdbcDaoSupport

import scala.collection.convert.decorateAsScala._

/**
  * Created by hanqi on 17-2-8.
  */
object FrontDao extends JdbcDaoSupport {

  this.setDataSource(Datasource.front)


  val batchRowMapper = BeanPropertyRowMapper.newInstance(classOf[Batch])
  val taskRowMapper = BeanPropertyRowMapper.newInstance(classOf[Task])
  val namedParameterJdbcTemplate = new NamedParameterJdbcTemplate(this.getDataSource)

  /**
    * 插入task
    *
    * @param task
    * @return
    */
  def insertTask(task: Task): Unit = {
    val sql = "insert ignore into merge_parquet_task(task_id,batch_id,app_id,table_name,impala_partition,piece_number,status,create_time,update_time) values(?,?,?,?,?,?,0,now(),now())"
    this.getJdbcTemplate.update(sql, task.getTaskId, task.getBatchId, task.getAppId, task.getTableName, task.getImpalaPartition, task.getPieceNumber)
  }

  def insertEmptyBatch(batchId: String): Unit = {
    val sql = "insert ignore into merge_parquet_batch(batch_id,app_ids,status,create_time,update_time) values(?,\"-2\",2,now(),now())"
    this.getJdbcTemplate.update(sql, batchId)
  }

  def todayBatch(batchId: String): Batch = {
    val sql = "select * from merge_parquet_batch where batch_id = ?"
    val list = this.getJdbcTemplate.query(sql, batchRowMapper, batchId)
    if (list.size() > 0) {
      list.get(0)
    } else {
      null
    }

  }

  def getAppIds(): collection.mutable.Buffer[Integer] = {
    val sql = "select id from company_app where is_delete = 0 and stop = 0 and id in (select main_id from app where has_data = 1)"
    this.getJdbcTemplate.queryForList(sql, classOf[Integer]).asScala
  }

  def getEventIds(appId: Integer): collection.mutable.Buffer[Integer] = {
    val sql = "select id from event where app_id = ? and is_delete = 0"
    this.getJdbcTemplate.queryForList(sql, classOf[Integer], appId).asScala
  }

  def getUnfinishedTaskByBatch(batchId: String): Seq[Task] = {
    val sql = "select * from merge_parquet_task where batch_id = ? and status = 0";
    logger.info("sql:"+sql)
    val parameterMap = new util.HashMap[String, Object]();
    val list = this.getJdbcTemplate.query(sql, taskRowMapper, batchId)
    list.asScala.toSeq
  }

  def getUnfinishedTaskByIds(taskIds: java.util.List[String]): util.List[Task] = {
    if (taskIds.isEmpty) {
      return new util.ArrayList[Task]()
    }
    val sql = "select * from merge_parquet_task where task_id in (:taskIds) and status = 0 ";
    val parameterMap = new util.HashMap[String, Object]();
    parameterMap.put("taskIds", taskIds);
    val list = this.namedParameterJdbcTemplate.query(sql, parameterMap, taskRowMapper)
    list
  }

  def isAllTaskFinished(batchId: String): Boolean = {
    val sql = "select count(*) from merge_parquet_task where status = 0 and batch_id = ?"
    this.getJdbcTemplate.queryForObject(sql, classOf[Integer], batchId) == 0
  }

  def updateBatchStatus(status: Integer, batchId: String): Unit = {
    val sql = "update merge_parquet_batch set status=? ,update_time = now() where batch_id=?";
    this.getJdbcTemplate.update(sql, status, batchId)
  }

  def updateTaskStatus(status: Integer, taskId: String): Unit = {

    val sql = "update merge_parquet_task set status = ? ,update_time = now() where task_id = ?"
    this.getJdbcTemplate.update(sql, status, taskId)
  }

  def getMergeAppIds(): collection.Seq[Integer] = {
    val sql = "select app_id from app_create_notice_kudu"
    return this.getJdbcTemplate.queryForList(sql, classOf[Integer]).asScala
  }

  def getBatchStatus(batchId: String): Option[Integer] = {
    val sql = "select status from merge_parquet_batch where batch_id = ?"
    val list = this.getJdbcTemplate.queryForList(sql, batchId);
    if (list.isEmpty) {
      None
    } else {
      Some(list.get(0).get("status").asInstanceOf[Integer])
    }
  }
  def getMergAppIds(startTime: String): Option[String] = {
    val sql = String.format("select app_ids from realtime_load where create_time > '%s' ",startTime)
    val list: util.List[util.Map[String, AnyRef]] = this.getJdbcTemplate.queryForList(sql);
    logger.info("sql:"+sql)
    if (list.isEmpty) {
      None
    } else {
      val set = new util.HashSet[String]()
      for (index <- 0 to list.size()-1){
        val appIdArr: Array[String] = list.get(index).get("app_ids").asInstanceOf[String].split(",")
        for (elem <- appIdArr) {
          if (StringUtils.isNotEmpty(elem)) {
            set.add(elem)
          }
        }
      }

      Some(set.toArray.mkString(","))
    }
  }

  def generateEmptyBatch(batchId: String): Unit = {
    val sql = "insert ignore into merge_parquet_batch(batch_id,app_ids,status,create_time,update_time) values(?,\"-1\",2,now(),now())"
    this.getJdbcTemplate.update(sql, batchId)
  }

  def generateNewBatch(batchId: String, appIds: String): Unit = {
    val sql = "insert ignore into merge_parquet_batch(batch_id,app_ids,status,create_time,update_time) values(?,?,0,now(),now())"
    this.getJdbcTemplate.update(sql, batchId, appIds)
  }
}
