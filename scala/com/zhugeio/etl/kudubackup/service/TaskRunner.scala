package com.zhugeio.etl.kudubackup.service

import java.text.SimpleDateFormat
import java.util.Calendar

import org.apache.log4j.Logger
import com.zhugeio.etl.kudubackup.Task
import com.zhugeio.etl.load.LoadConfig
import com.zhugeio.etl.kudubackup.dao.{FrontDao, ImpalaDao}
import com.zhugeio.etl.kudubackup.common.TableNameUtil

/**
  * Created by hanqi on 17-2-28.
  */
object TaskRunner {

  val logger = Logger.getLogger(this.getClass);

  val cleanDays = LoadConfig.getInt(LoadConfig.CLEAN_DAYS)
  val calendar = Calendar.getInstance()
  val calendar1 = Calendar.getInstance()
  calendar1.add(Calendar.DATE, -1)
  val curDayId = new SimpleDateFormat("yyyyMMdd").format(calendar1.getTime)
  calendar.add(Calendar.DATE, cleanDays)
  val cleanDayId = new SimpleDateFormat("yyyyMMdd").format(calendar.getTime)

  def runTask(task: Task): Unit = {

    val tableName = task.getTableName()
    val taskId = task.getTaskId()
    val appId = task.getAppId
    val tableType = TableNameUtil.getTableType(tableName)
    tableType match {
      case TableNameUtil.B_USER => {
        handleBUser(appId,taskId)
      };
      case TableNameUtil.B_DEVICE => {
        handleBDevice(appId,taskId)
      };
      case TableNameUtil.B_USER_PROPERTY => {
        handleBUserProperty(appId,taskId)
      };
      case TableNameUtil.B_USERID_MAPPING => {
        handleBUserIdMapping(appId,taskId)
      };
    }
    FrontDao.updateTaskStatus(Task.TASK_FINISHED,task.getTaskId)
  }

  def handleBUser(appId:Integer,taskId:String): Unit ={
    val backupTableName = "iback_user_"+appId+"_"+curDayId
    val sql = "CREATE TABLE IF NOT EXISTS "+backupTableName+" (device_id BIGINT,zg_id BIGINT,user_id BIGINT,begin_date BIGINT,platform SMALLINT) STORED AS PARQUET"
    ImpalaDao.executeSQL(sql)
    ImpalaDao.truncateTable(backupTableName)
    ImpalaDao.backupTable(backupTableName,"b_user_"+appId)
    ImpalaDao.dropTable("iback_user_"+appId+"_"+cleanDayId)
  }

  def handleBDevice(appId:Integer,taskId:String): Unit ={
    val backupTableName = "iback_device_"+appId+"_"+curDayId
    val sql = "CREATE TABLE IF NOT EXISTS "+backupTableName+" (device_id BIGINT,device_md5 STRING,platform SMALLINT,device_type STRING,l INT,h INT,device_brand STRING,device_model STRING,resolution STRING,phone STRING,imei STRING,mac STRING,is_prison_break SMALLINT,is_crack SMALLINT,language STRING,timezone STRING,attr1 STRING,attr2 STRING,attr3 STRING,attr4 STRING,attr5 STRING,last_update_date BIGINT) STORED AS PARQUET"
    ImpalaDao.executeSQL(sql)
    ImpalaDao.truncateTable(backupTableName)
    ImpalaDao.backupTable(backupTableName,"b_device_"+appId)
    ImpalaDao.dropTable("iback_device_"+appId+"_"+cleanDayId)
  }

  def handleBUserProperty(appId:Integer,taskId:String): Unit ={
    val backupTableName = "iback_user_property_"+appId+"_"+curDayId
    val sql = "CREATE TABLE IF NOT EXISTS "+backupTableName+" (zg_id BIGINT,property_id INT,user_id BIGINT,property_name STRING,property_data_type STRING,property_value STRING,platform SMALLINT ,last_update_date BIGINT) STORED AS PARQUET"
    ImpalaDao.executeSQL(sql)
    ImpalaDao.truncateTable(backupTableName)
    ImpalaDao.backupTable(backupTableName,"b_user_property_"+appId)
    ImpalaDao.dropTable("iback_user_property_"+appId+"_"+cleanDayId)
  }

  def handleBUserIdMapping(appId:Integer,taskId:String): Unit ={
    val backupTableName = "iback_userid_mapping_"+appId+"_"+curDayId
    val sql = "CREATE TABLE IF NOT EXISTS "+backupTableName+" (zg_fid BIGINT, zg_mid BIGINT,cfuid STRING,cuid STRING) STORED AS PARQUET"
    ImpalaDao.executeSQL(sql)
    ImpalaDao.truncateTable(backupTableName)
    ImpalaDao.backupTable(backupTableName,"b_userid_mapping_"+appId)
    ImpalaDao.dropTable("iback_userid_mapping_"+appId+"_"+cleanDayId)
  }

}


