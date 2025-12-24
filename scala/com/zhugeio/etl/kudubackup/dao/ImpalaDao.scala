package com.zhugeio.etl.kudubackup.dao


import com.zhugeio.etl.load.commons.Datasource
import org.apache.log4j.Logger
import org.springframework.jdbc.core.support.JdbcDaoSupport

/**
  * Created by hanqi on 17-3-29.
  */
object ImpalaDao extends JdbcDaoSupport{
  val logger1 = Logger.getLogger(this.getClass)
  this.setDataSource(Datasource.impalaDS)

  def dropTable(tmpTable:String):Unit={
    val startTime = System.currentTimeMillis()
    val sql = "DROP TABLE IF EXISTS "+tmpTable
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql+":"+(System.currentTimeMillis() - startTime))
  }

  def executeSQL(sql:String):Unit={
    val startTime = System.currentTimeMillis()
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql+":"+(System.currentTimeMillis() - startTime))
  }

  def truncateTable(table:String):Unit={
    val startTime = System.currentTimeMillis()
    val sql = "truncate table "+table
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql+":"+(System.currentTimeMillis() - startTime))
  }

  def backupTable(t1:String,t2:String):Unit={
    val startTime = System.currentTimeMillis()
    val sql = "insert into "+t1+" select * from "+t2
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql+":"+(System.currentTimeMillis() - startTime))
  }
}
