package com.zhugeio.etl.anony.dao

import java.sql.Timestamp
import java.util

import com.zhugeio.etl.load.commons.Datasource
import com.zhugeio.etl.anony.{Batch, Task, TaskStep}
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

  def createTables(): Unit = {
    val sql1 = "CREATE TABLE IF NOT EXISTS anony_batch ( batch_id varchar(250) NOT NULL, app_ids text, status int(2) NOT NULL DEFAULT '0' COMMENT '0 init, 1 init success, 2 success', create_time datetime NOT NULL, update_time datetime NOT NULL, PRIMARY KEY (batch_id)) ENGINE=InnoDB DEFAULT CHARSET=utf8"
    this.getJdbcTemplate.execute(sql1)
    val sql2 = "CREATE TABLE IF NOT EXISTS anony_task (task_id varchar(250) NOT NULL,batch_id varchar(250) NOT NULL,app_id int(11) NOT NULL,status int(2) NOT NULL DEFAULT '0' COMMENT '0 init, 1 success',create_time datetime NOT NULL,update_time datetime NOT NULL,PRIMARY KEY (task_id),KEY batchId (batch_id)) ENGINE=InnoDB DEFAULT CHARSET=utf8"
    this.getJdbcTemplate.execute(sql2)
    val sql3 = "CREATE TABLE IF NOT EXISTS anony_task_step (task_id varchar(250) NOT NULL,batch_id varchar(250) NOT NULL,app_id int(11) NOT NULL,step_num int(2) NOT NULL DEFAULT '0' COMMENT '0,1,2,3,4,5,6,7,8',create_time datetime NOT NULL,update_time datetime NOT NULL,comment varchar(250) NOT NULL,PRIMARY KEY (task_id,step_num),KEY batchId (batch_id)) ENGINE=InnoDB DEFAULT CHARSET=utf8"
    this.getJdbcTemplate.execute(sql3)
  }

  def generateEmptyAppIdBatch(batchId: String): Unit = {
    val sql = "insert ignore into anony_batch values(?,'-2',2,now(),now())"
    this.getJdbcTemplate.update(sql, batchId)
  }

  def generateNewBatch(batch: Batch): Unit = {
    val sql = "insert ignore into anony_batch(batch_id,app_ids,status,create_time,update_time) values(?,?,0,now(),now())"
    this.getJdbcTemplate.update(sql, batch.getBatchId, batch.getAppIds)
  }

  /**
    * 插入task
    *
    * @param task
    * @return
    */
  def insertTask(task: Task): Unit = {
    val sql = "insert ignore into anony_task(task_id,batch_id,app_id,status,create_time,update_time) values(?,?,?,?,now(),now())"
    this.getJdbcTemplate.update(sql, task.getTaskId, task.getBatchId, task.getAppId, task.getStatus)
  }

  /**
    * 插入taskStep
    *
    * @param taskStep
    * @return
    */
  def insertTaskStep(taskStep: TaskStep): Unit = {
    val sql = "insert ignore into anony_task_step(task_id,batch_id,app_id,step_num,create_time,update_time,comment) values(?,?,?,?,now(),now(),?)"
    this.getJdbcTemplate.update(sql, taskStep.getTaskId, taskStep.getBatchId, taskStep.getAppId, taskStep.getStepNum, taskStep.getComment)
  }

  def updateBatchStatus(batchStatus: Integer, batchId: String): Unit = {
    val sql = "update anony_batch set status = ?,update_time = now() where batch_id = ?"
    this.getJdbcTemplate.update(sql, batchStatus, batchId)
  }

  def todayBatch(batchId: String): Batch = {
    val sql = "select * from anony_batch where batch_id = ?"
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

  def getUnfinishedTaskByBatch(batchId: String): Seq[Task] = {
    val sql = "select * from anony_task where batch_id = ? and status != 1";
    val parameterMap = new util.HashMap[String, Object]();
    val list = this.getJdbcTemplate.query(sql, taskRowMapper, batchId)
    list.asScala
  }

  /**
    * 判断TASK是否完成
    *
    * @return 是否
    */
  def isTaskFinish(taskId: String): Boolean = {
    val sql = "select count(*) from anony_task where task_id = ? and status = 1 ";
    val cnt = this.getJdbcTemplate.queryForObject(sql, classOf[Integer], taskId)
    cnt == 1
  }


  def isAllTaskFinished(batchId: String): Boolean = {
    val sql = "select count(*) from anony_task where status != 1 and batch_id = ?"
    this.getJdbcTemplate.queryForObject(sql, classOf[Integer], batchId) == 0
  }

  def getUnfinishedTaskByIds(taskIds: java.util.List[String]): Set[Task] = {
    if (taskIds.isEmpty) {
      return new util.ArrayList[Task]().asScala.toSet
    }
    val sql = "select * from anony_task where task_id in (:taskIds) and status != 1 ";
    val parameterMap = new util.HashMap[String, Object]();
    parameterMap.put("taskIds", taskIds);
    val list = this.namedParameterJdbcTemplate.query(sql, parameterMap, taskRowMapper);
    list.asScala.toSet
  }

  def getOldName(kuduBaseName: String): String = {
    val sql = "select old_name from kudu_exchange where base_name = ?"
    this.getJdbcTemplate.queryForObject(sql, classOf[String], kuduBaseName)
  }

  def getStepNum(taskId: String): Integer = {
    val sql = "select max(step_num) from anony_task_step where task_id = ?"
    this.getJdbcTemplate.queryForObject(sql, classOf[Integer], taskId)
  }

  def insertFinishedTaskStep(task: Task, stepNum: Integer, comment: String): Unit = {
    val sql = "insert ignore into anony_task_step(task_id,batch_id,app_id,step_num,create_time,update_time,comment) values(?,?,?,?,now(),now(),?)"
    this.getJdbcTemplate.update(sql, task.getTaskId, task.getBatchId, task.getAppId, stepNum, comment)
  }

  def updateTaskStatus(status: Integer, task: Task): Unit = {
    val sql = "update anony_task set status = ?,update_time = now() where task_id = ?"
    this.getJdbcTemplate.update(sql, status, task.getTaskId)
  }

  def getBatchStatus(batchId: String): Option[Integer] = {
    val sql = "select status from anony_batch where batch_id = ?"
    val list = this.getJdbcTemplate.queryForList(sql, batchId);
    if (list.isEmpty) {
      None
    } else {
      Some(list.get(0).get("status").asInstanceOf[Integer])
    }
  }

  def generateEmptyBatch(batchId: String): Unit = {
    val sql = "insert ignore into anony_batch(batch_id,app_ids,status,create_time,update_time) values(?,\"-1\",2,now(),now())"
    this.getJdbcTemplate.update(sql, batchId)
  }

  def generateNotOpenBatch(batchId: String): Unit = {
    val sql = "insert ignore into anony_batch(batch_id,app_ids,status,create_time,update_time) values(?,\"-2\",2,now(),now())"
    this.getJdbcTemplate.update(sql, batchId)
  }

  def generateAnonyBatch(batchId: String, appIds: String): Unit = {
    val sql = "insert ignore into anony_batch(batch_id,app_ids,status,create_time,update_time) values(?,?,0,now(),now())"
    this.getJdbcTemplate.update(sql, batchId, appIds)
  }

}
