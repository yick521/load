package com.zhugeio.etl.load.dao

import com.zhugeio.etl.load.RealTimeLoadBatch
import com.zhugeio.etl.load.commons.Datasource
import org.springframework.jdbc.core.BeanPropertyRowMapper
import org.springframework.jdbc.core.support.JdbcDaoSupport

import java.util.Date
import scala.collection.convert.decorateAsScala._

object FrontDao extends JdbcDaoSupport {

  this.setDataSource(Datasource.front)
  val realTimeLoadRowMapper = BeanPropertyRowMapper.newInstance(classOf[RealTimeLoadBatch])

  def createTable() {
    val sql = "CREATE TABLE IF NOT EXISTS `realtime_load` (\n" +
      "  `batch_id` varchar(250) NOT NULL,\n" +
      "  `app_ids` text,\n" +
      "  `status` int(2) NOT NULL DEFAULT '0' COMMENT '0 start,1 success',\n" +
      "  `create_time` datetime NOT NULL,\n" +
      "  `update_time` datetime NOT NULL,\n" +
      "  PRIMARY KEY (`batch_id`)\n" + ")\n"
    this.getJdbcTemplate.execute(sql)
    val sql1 = "CREATE TABLE IF NOT EXISTS `kudu_backup_batch` (\n" +
      "  `batch_id` varchar(250) NOT NULL,\n" +
      "  `app_ids` text,\n" +
      "  `status` int(2) NOT NULL DEFAULT '0' COMMENT '0 init, 1 init success, 2 success',\n" +
      "  `create_time` datetime NOT NULL,\n" +
      "  `update_time` datetime NOT NULL,\n" +
      " PRIMARY KEY (`batch_id`)\n)"
    this.getJdbcTemplate.execute(sql1)
    val sql2 = "CREATE TABLE IF NOT EXISTS `kudu_backup_task` (\n" +
      "  `task_id` varchar(250) NOT NULL,\n" +
      "  `batch_id` varchar(250) NOT NULL,\n" +
      "  `app_id` int(11) NOT NULL,\n" +
      "  `table_name` varchar(250) NOT NULL,\n" +
      "  `status` int(2) NOT NULL DEFAULT '0' COMMENT '0 init, 1 exesql, 2 success',\n" +
      "  `create_time` datetime NOT NULL,\n" +
      "  `update_time` datetime NOT NULL,\n" +
      "  PRIMARY KEY (`task_id`),\n" +
      "  KEY `batchId` (`batch_id`),\n" +
      "  KEY `tableName` (`table_name`)\n)"
    this.getJdbcTemplate.execute(sql2)
  }

  def getPreviousUnfinishedBatchNum(todayBatchId: String): Int = {
    val sql = "select count(*) from realtime_load where batch_id < ? and status = 0;"
    val count = this.getJdbcTemplate.queryForObject(sql, classOf[Integer], todayBatchId)
    count
  }

  def updateBatchStatus(batchId: String, status: Integer): Unit = {
    val sql = "update realtime_load set status = ?,update_time = now() where batch_id = ?"
    this.getJdbcTemplate.update(sql, status, batchId)
  }

  def getLastUnFinishedBatchId(): RealTimeLoadBatch = {
    val sql = "select * from realtime_load where status = 0"
    val list = this.getJdbcTemplate.query(sql, realTimeLoadRowMapper)
    if (list.size > 0) list.get(0)
    else null
  }

  def getTodayBatch(batchId: String): RealTimeLoadBatch = {
    val sql = "select * from realtime_load where batch_id = ?"
    val list = this.getJdbcTemplate.query(sql, realTimeLoadRowMapper, batchId)
    if (list.size > 0) list.get(0)
    else null
  }

  def getAppIds(sql: String): collection.mutable.Buffer[String] = {
    val list = this.getJdbcTemplate.queryForList(sql, classOf[String])
    list.asScala
  }

  def generateNewBatch(batch: RealTimeLoadBatch) {
    val sql = "insert into realtime_load(batch_id,app_ids,status,create_time,update_time) values(?,?,?,now(),now())"
    this.getJdbcTemplate.update(sql, batch.getBatchId, batch.getAppIds, batch.getStatus)
  }

  def getCreateTime(batchId: String) = {
    val sql = "SELECT create_time from realtime_load WHERE batch_id = '" + batchId + "'"
    this.getJdbcTemplate.queryForObject(sql, classOf[Date])
  }

}