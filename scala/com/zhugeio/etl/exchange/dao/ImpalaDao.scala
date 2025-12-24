package com.zhugeio.etl.exchange.dao

import com.zhugeio.etl.kuduhdfs.common.MapFormatUtil
import org.springframework.jdbc.core.support.JdbcDaoSupport
import com.zhugeio.etl.load.commons.Datasource
import org.apache.log4j.Logger
import org.springframework.jdbc.UncategorizedSQLException

import java.io.{BufferedReader, InputStreamReader}
import java.util

/**
  * Created by hanqi on 17-6-20.
  */
object ImpalaDao extends JdbcDaoSupport {

  val logger1 = Logger.getLogger(this.getClass)

  this.setDataSource(Datasource.impalaDS)

  private var eventAll: String = null
  private var eventAttr: String = null

  def init(): Unit = {
    var line: String = null;
    val appTableReader: BufferedReader = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("event_tables")))
    line = appTableReader.readLine()
    while (line != null) {
      if (line.contains("kudu_event_all")) {
        eventAll = line.trim()
      } else if (line.contains("kudu_event_attr")) {
        eventAttr = line.trim()
      }
      line = appTableReader.readLine()
    }
    appTableReader.close()
  }

  init()

  def getRecordNum(tableName: String): Integer = {
    val sql = "select count(*) from " + tableName
    logger1.info(sql)
    this.getJdbcTemplate.queryForObject(sql, classOf[Integer])
  }

  /**
    * 插入
    *
    * @param insertTableName 插入表名
    * @param oldTableName    表名
    */
  def insert(bakTableName: String, tableName: String): Unit = {
    val sql = "insert into " + bakTableName + " select * from " + tableName
    executeSQL(sql)
  }

  def deleteTable(table: String): Unit = {
    val sql = "delete from " + table
    executeSQL(sql)
  }


  def createEventAll(kuduTable: String): Unit = {
    val map: util.Map[String, Object] = new util.HashMap[String, Object]()
    map.put("kudu_event_all", kuduTable)
    val sql = MapFormatUtil.format(eventAll, map)
    this.getJdbcTemplate.execute(sql)
    isSuccessAll(kuduTable)
  }

  def createEventAttr(kuduTable: String): Unit = {
    val map: util.Map[String, Object] = new util.HashMap[String, Object]()
    map.put("kudu_event_attr", kuduTable)
    val sql = MapFormatUtil.format(eventAttr, map)
    this.getJdbcTemplate.execute(sql)
    isSuccessAttr(kuduTable)
  }

  def querySQL(sql: String) = {
    this.getJdbcTemplate.queryForList(sql)
    logger1.info(sql)
  }

  def executeSQL(sql: String) = {
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql)
  }

  def isSuccessAll(kuduTable: String): Unit = {
    var is = false
    try {
      querySQL("select 1 from " + kuduTable + " limit 1 ")
    } catch {
      case e: UncategorizedSQLException => {
        executeSQL("drop table if exists " + kuduTable)
        is = true
      }
    }
    if (is) {
      createEventAll(kuduTable)
      isSuccessAll(kuduTable)
    }
  }

  def isSuccessAttr(kuduTable: String): Unit = {
    var is = false
    try {
      querySQL("select 1 from " + kuduTable + " limit 1 ")
    } catch {
      case e: UncategorizedSQLException => {
        executeSQL("drop table if exists " + kuduTable)
        is = true
      }
    }
    if (is) {
      createEventAttr(kuduTable)
      isSuccessAttr(kuduTable)
    }
  }
}
