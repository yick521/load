package com.zhugeio.etl.kudubackup.dao

import java.util
import com.zhugeio.etl.kudubackup.{Batch, Task}
import com.zhugeio.etl.load.commons.Datasource
import org.springframework.jdbc.core.BeanPropertyRowMapper
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate
import org.springframework.jdbc.core.support.JdbcDaoSupport
import scala.collection.convert.decorateAsScala._

/**
  * Created by hanqi on 17-2-8.
  */
object FrontDao extends JdbcDaoSupport{

  this.setDataSource(Datasource.front)

  val batchRowMapper = BeanPropertyRowMapper.newInstance(classOf[Batch])
  val taskRowMapper = BeanPropertyRowMapper.newInstance(classOf[Task])
  val namedParameterJdbcTemplate = new NamedParameterJdbcTemplate(this.getDataSource)

  def getBatchStatus(batchId:String):Option[Integer]={
    val sql = "select status from kudu_backup_batch where batch_id = ?"
    val list = this.getJdbcTemplate.queryForList(sql, batchId);
    if (list.isEmpty) {
      return None;
    } else {
      return Some(list.get(0).get("status").asInstanceOf[Integer])
    }
  }

  def generateEmptyBatch(batchId:String):Unit={
    val sql = "insert ignore into kudu_backup_batch(batch_id,app_ids,status,create_time,update_time) values(?,\"-1\",2,now(),now())"
    this.getJdbcTemplate.update(sql,batchId)
  }

  def generateNewBatch(batchId:String,appIds:String):Unit={
    val sql = "insert ignore into kudu_backup_batch(batch_id,app_ids,status,create_time,update_time) values(?,?,0,now(),now())"
    this.getJdbcTemplate.update(sql,batchId,appIds)
  }

  /**
    * 插入task
    * @param task
    * @return
    */
  def insertTask(task:Task): Unit ={
    val sql = "insert ignore into kudu_backup_task(task_id,batch_id,app_id,table_name,status,create_time,update_time) values(?,?,?,?,?,now(),now())"
    this.getJdbcTemplate.update(sql,task.getTaskId,task.getBatchId,task.getAppId,task.getTableName,task.getStatus)
  }

  def updateBatchStatus(status:Integer,batchId:String): Unit ={
    val sql = "update kudu_backup_batch set status=? ,update_time = now() where batch_id=?";
    this.getJdbcTemplate.update(sql,status,batchId)
  }

  def getUnfinishedTaskByBatch(batchId: String):Seq[Task]={

    val sql = "select * from kudu_backup_task where batch_id = ? and status = 0";
    val parameterMap = new util.HashMap[String,Object]();
    val list = this.getJdbcTemplate.query(sql,taskRowMapper,batchId)
    list.asScala.toSeq
  }

  def isAllTaskFinished(batchId: String): Boolean ={
    val sql = "select count(*) from kudu_backup_task where status = 0 and batch_id = ?"
    this.getJdbcTemplate.queryForObject(sql,classOf[Integer],batchId) == 0
  }

  def getUnfinishedTaskByIds(taskIds:java.util.List[String]):util.List[Task]={
    if(taskIds.isEmpty){
      return new util.ArrayList[Task]()
    }
    val sql = "select * from kudu_backup_task where task_id in (:taskIds) and status = 0 ";
    val parameterMap = new util.HashMap[String,Object]();
    parameterMap.put("taskIds",taskIds);
    val list = this.namedParameterJdbcTemplate.query(sql,parameterMap,taskRowMapper)
    list
  }

  def updateTaskStatus(status:Integer,taskId:String): Unit ={

    val sql = "update kudu_backup_task set status = ? ,update_time = now() where task_id = ?"
    this.getJdbcTemplate.update(sql,status,taskId)
  }

  def generateNotOpenBatch(batchId:String):Unit={
    val sql = "insert ignore into kudu_backup_batch(batch_id,app_ids,status,create_time,update_time) values(?,\"-2\",2,now(),now())"
    this.getJdbcTemplate.update(sql,batchId)
  }
}
