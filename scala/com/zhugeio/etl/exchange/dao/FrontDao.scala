package com.zhugeio.etl.exchange.dao

import java.sql.Timestamp
import java.util
import com.zhugeio.etl.load.commons.Datasource
import com.zhugeio.etl.exchange.{Batch, KuduExchange, Task}
import com.zhugeio.etl.load.service.LoadService
import org.springframework.jdbc.core.BeanPropertyRowMapper
import org.springframework.jdbc.core.namedparam.{MapSqlParameterSource, NamedParameterJdbcTemplate}
import org.springframework.jdbc.core.simple.ParameterizedBeanPropertyRowMapper
import org.springframework.jdbc.core.support.JdbcDaoSupport

import scala.collection.convert.decorateAsScala._

/**
  * Created by hanqi on 17-2-8.
  */
object FrontDao extends JdbcDaoSupport {

  this.setDataSource(Datasource.front)

  //val batchRowMapper = BeanPropertyRowMapper.newInstance(classOf[Batch])
  //val taskRowMapper = BeanPropertyRowMapper.newInstance(classOf[Task])
  val kuduExchange = BeanPropertyRowMapper.newInstance(classOf[KuduExchange])
  val namedParameterJdbcTemplate = new NamedParameterJdbcTemplate(this.getDataSource)

  def generateKUDUExchange(batchId: String): Unit = {
    val sql = "insert ignore into exchange_batch(batch_id,status,create_time,update_time) values(?,0,now(),now())"
    this.getJdbcTemplate.update(sql, batchId)
  }

  def getAllUnInitKUDUExchangeTaskInfo(appIds: util.List[Integer], batchId: String): Set[KuduExchange] = {
    val parameters = new MapSqlParameterSource();
    parameters.addValue("appIds", appIds);
    parameters.addValue("batchId", batchId)
    var sql = "select * from kudu_exchange where app_id in (:appIds) and base_name not in (select base_name from exchange_task where batch_id = :batchId);"
    if("false".equals(LoadService.loadEventAll)){
      sql = "select * from kudu_exchange where app_id in (:appIds) and base_name like 'kudu_b_user_event_attr_%'  and base_name not in (select base_name from exchange_task where batch_id = :batchId);"
    }
    println("getAllUnInitKUDUExchangeTaskInfo sql:"+sql)
    val list = this.namedParameterJdbcTemplate.query(sql, parameters, kuduExchange)
    list.asScala.toSet
  }

  def insertTask(task: Task): Unit = {
    val sql = "insert ignore into exchange_task(task_id,batch_id,app_id,base_name,begin_name,status,create_time,update_time) values(?,?,?,?,?,0,now(),now())"
    this.getJdbcTemplate.update(sql, task.getTaskId, task.getBatchId, task.getAppId, task.getBaseName, task.getBeginName)
  }

  def updateBatchStatus(batchStatus: Integer, batchId: String): Unit = {
    val sql = "update exchange_batch set status = ?,update_time = now() where batch_id = ?"
    this.getJdbcTemplate.update(sql, batchStatus, batchId)
  }

  def updateKuduExchangeTableName(currentName: String, oldName: String, baseName: String): Unit = {
    val sql = "update kudu_exchange set current_name = ?,old_name = ?,update_time = now(),update_day = date_format(now(),'%Y%m%d') where base_name = ?"
    this.getJdbcTemplate.update(sql, oldName, currentName, baseName)
  }

  def updateTask(endName: String, status: Integer, baseName: String, batchId: String): Unit = {
    val sql = "update exchange_task set end_name = ?,status = ?,update_time = now() where base_name = ? and batch_id = ?"
    this.getJdbcTemplate.update(sql, endName, status, baseName, batchId)
  }

  def isAllTaskFinished(batchId: String): Boolean = {
    val sql = "select count(*) from exchange_task where status = 0 and batch_id = ?"
    this.getJdbcTemplate.queryForObject(sql, classOf[Integer], batchId) == 0
  }

  def getBatchStatus(batchId: String): Option[Integer] = {
    val sql = "select status from exchange_batch where batch_id = ?"
    val list = this.getJdbcTemplate.queryForList(sql, batchId);
    if (list.isEmpty) {
      None
    } else {
      Some(list.get(0).get("status").asInstanceOf[Integer])
    }
  }

  def generateEmptyBatch(batchId: String): Unit = {
    val sql = "insert ignore into exchange_batch(batch_id,status,create_time,update_time) values(?,2,now(),now())"
    this.getJdbcTemplate.update(sql, batchId)
  }

  def getUnFinishedTaskInfo(batchId: String): Set[KuduExchange] = {
    val sql = "select * from kudu_exchange where base_name in (select base_name from exchange_task where batch_id = ? and status = 0)"
    val list = this.getJdbcTemplate.query(sql, kuduExchange, batchId)
    list.asScala.toSet
  }

}
