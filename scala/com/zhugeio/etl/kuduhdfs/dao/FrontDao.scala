package com.zhugeio.etl.kuduhdfs.dao

import java.sql.Timestamp
import java.util

import com.zhugeio.etl.load.commons.Datasource
import com.zhugeio.etl.kuduhdfs.{Batch, Task, SubTask}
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
  val subTaskRowMapper = BeanPropertyRowMapper.newInstance(classOf[SubTask])
  val namedParameterJdbcTemplate = new NamedParameterJdbcTemplate(this.getDataSource)

  /**
    * 判断TASK是否完成
    * @return 是否
    */
  def isTaskFinish(taskId:String):Boolean= {
    val sql = "select count(*) from kudu_parquet_task where task_id = ? and status = 3 ";
    val cnt = this.getJdbcTemplate.queryForObject(sql,classOf[Integer],taskId)
    cnt == 1
  }

  def isSubTaskFinish(subTaskId:String):Boolean= {
    val sql = "select count(*) from kudu_parquet_sub_task where sub_task_id = ? and status = 2 ";
    val cnt = this.getJdbcTemplate.queryForObject(sql,classOf[Integer],subTaskId)
    cnt == 1
  }

  def updateSubTaskBegin(subTaskId:String): Unit ={
    val sql = "update kudu_parquet_sub_task set status = 1,update_time = now() where sub_task_id = ? "
    this.getJdbcTemplate.update(sql,subTaskId);
  }

  def updateTaskSuccess(taskId:String): Unit ={
    val sql = "update kudu_parquet_task set status = 3,update_time = now() where task_id = ?"
    this.getJdbcTemplate.update(sql,taskId)
  }

  def updateBatchStatus(batchStatus:Integer,batchId:String):Unit={
    val sql = "update kudu_parquet_batch set status = ?,update_time = now() where batch_id = ?"
    this.getJdbcTemplate.update(sql,batchStatus,batchId)
  }

  def getUnfinishedTaskByIds(taskIds:java.util.List[String]):Set[Task]={
    if(taskIds.isEmpty){
      return new util.ArrayList[Task]().asScala.toSet
    }
    val sql = "select * from kudu_parquet_task where task_id in (:taskIds) and status != 3 ";
    val parameterMap = new util.HashMap[String,Object]();
    parameterMap.put("taskIds",taskIds);
    val list = this.namedParameterJdbcTemplate.query(sql,parameterMap,taskRowMapper);
    list.asScala.toSet
  }

  def getUnRebuildKuduTableTasks(batchId:String):Set[Task]={
    val sql = "select * from kudu_parquet_task where batch_id = ? and status = 2";
    val list = this.getJdbcTemplate.query(sql,taskRowMapper,batchId);
    list.asScala.toSet
  }

  def getUnfinishedSubTaskByIds(subTaskIds:java.util.List[String]):Set[SubTask]={
    if(subTaskIds.isEmpty){
      return new util.ArrayList[SubTask]().asScala.toSet
    }
    val sql = "select * from kudu_parquet_sub_task where sub_task_id in (:subTaskIds) and status != 2 order by rand()";
    val parameterMap = new util.HashMap[String,Object]();
    parameterMap.put("subTaskIds",subTaskIds);
    val list = this.namedParameterJdbcTemplate.query(sql,parameterMap,subTaskRowMapper);
    list.asScala.toSet
  }

  /**
    * 插入task
    * @param task
    * @return
    */
  def insertTask(task:Task): Unit ={
    val sql = "insert ignore into kudu_parquet_task(task_id,batch_id,app_id,table_name,status,create_time,update_time) values(?,?,?,?,0,now(),now())"
    this.getJdbcTemplate.update(sql,task.getTaskId,task.getBatchId,task.getAppId,task.getTableName)
  }


  def generateNewBatch(batch:Batch): Unit ={
    val sql = "insert ignore into kudu_parquet_batch(batch_id,app_ids,status,create_time,update_time) values(?,?,0,now(),now())"
    this.getJdbcTemplate.update(sql,batch.getBatchId,batch.getAppIds)
  }

  def generateNullBatch(batchId:String): Unit ={
    val sql = "insert ignore into kudu_parquet_batch(batch_id,app_ids,status,create_time,update_time) values(?,\"-1\",2,now(),now())"
    this.getJdbcTemplate.update(sql,batchId)
  }


  def isAllTaskFinished(batchId: String): Boolean ={
    val sql = "select count(*) from kudu_parquet_task where status != 3 and batch_id = ?"
    this.getJdbcTemplate.queryForObject(sql,classOf[Integer],batchId) == 0
  }

  def todayBatch(batchId:String):Batch={
    val sql = "select * from kudu_parquet_batch where batch_id = ?"
    val list = this.getJdbcTemplate.query(sql,batchRowMapper,batchId)
    if(list.size() > 0){
      list.get(0)
    }else{
      null
    }
  }

  def getUnfinishedSubTaskByBatch(batchId: String):Seq[SubTask]={
    val sql = "select * from kudu_parquet_sub_task where batch_id = ? and status != 2";
    val parameterMap = new util.HashMap[String,Object]();
    val list = this.getJdbcTemplate.query(sql,subTaskRowMapper,batchId)
    list.asScala
  }

  def getOldName(kuduBaseName:String):String={
    val sql = "select old_name from kudu_exchange where base_name = ?"
    this.getJdbcTemplate.queryForObject(sql,classOf[String],kuduBaseName)
  }

  def insertEmptySubTask(subTaskId:String,taskId:String,batchId:String,appId:Integer,tableName:String,partitions:String):Unit={
    val sql = "insert ignore into kudu_parquet_sub_task(sub_task_id,task_id,batch_id,app_id,table_name,partitions,status,create_time,update_time) values(?,?,?,?,?,?,2,now(),now())"
    this.getJdbcTemplate.update(sql,subTaskId,taskId,batchId,appId,tableName,partitions)
  }

  def insertSubTask(subTaskId:String,taskId:String,batchId:String,appId:Integer,tableName:String,partitions:String):Unit={
    val sql = "insert ignore into kudu_parquet_sub_task(sub_task_id,task_id,batch_id,app_id,table_name,partitions,status,create_time,update_time) values(?,?,?,?,?,?,0,now(),now())"
    this.getJdbcTemplate.update(sql,subTaskId,taskId,batchId,appId,tableName,partitions)
  }

  def updateTaskSubInit(taskId:String): Unit ={
    val sql = "update kudu_parquet_task set status = 1,update_time = now() where task_id = ?"
    this.getJdbcTemplate.update(sql,taskId)
  }

  def getUnfinishedPartition(subTaskId:String):String={
    val sql = "select partitions from kudu_parquet_sub_task where sub_task_id = ? and status != 2"
    this.getJdbcTemplate.queryForObject(sql,classOf[String],subTaskId)
  }

  def updateSubTaskStatusFinished(subTaskId:String):Unit={
    val sql = "update kudu_parquet_sub_task set status = 2,update_time = now() where sub_task_id = ? "
    this.getJdbcTemplate.update(sql,subTaskId);
  }

  def getBatchStatus(batchId:String):Option[Integer]={
    val sql = "select status from kudu_parquet_batch where batch_id = ?"
    val list = this.getJdbcTemplate.queryForList(sql, batchId);
    if (list.isEmpty) {
      return None;
    } else {
      return Some(list.get(0).get("status").asInstanceOf[Integer])
    }
  }

  def generateEmptyBatch(batchId:String):Unit={
    val sql = "insert ignore into kudu_parquet_batch(batch_id,app_ids,status,create_time,update_time) values(?,\"-1\",2,now(),now())"
    this.getJdbcTemplate.update(sql,batchId)
  }

  def generateKuduHdfs(batchId:String,appIds:String):Unit={
    val sql = "insert ignore into kudu_parquet_batch(batch_id,app_ids,status,create_time,update_time) values(?,?,0,now(),now())"
    this.getJdbcTemplate.update(sql,batchId,appIds)
  }

  def isAllSubTaskFinished(batchId: String): Boolean ={
    val sql = "select count(*) from kudu_parquet_sub_task where status != 2 and batch_id = ?"
    this.getJdbcTemplate.queryForObject(sql,classOf[Integer],batchId) == 0
  }

  def updateTaskBeginRebuild(batchId:String): Unit ={
    val sql = "update kudu_parquet_task set status = 2,update_time = now() where batch_id = ? and status = 1"
    this.getJdbcTemplate.update(sql,batchId)
  }
}
