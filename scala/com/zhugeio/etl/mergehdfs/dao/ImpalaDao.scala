package com.zhugeio.etl.mergehdfs.dao

import java.io.{BufferedReader, InputStreamReader}
import com.zhugeio.etl.mergehdfs.common.TableNameUtil
import com.zhugeio.etl.load.commons.Datasource
import org.apache.log4j.Logger
import org.springframework.jdbc.core.support.JdbcDaoSupport

import scala.collection.mutable

/**
  * Created by hanqi on 17-3-29.
  */
object ImpalaDao extends JdbcDaoSupport{
  val logger1 = Logger.getLogger(this.getClass)
  this.setDataSource(Datasource.impalaDS)
  var tableAttrMap: mutable.HashMap[String,String] = new mutable.HashMap[String,String]()

  def init():Unit={
    val bufferedReader: BufferedReader = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("tableAttr")))
    var line: String = bufferedReader.readLine()
    while(line != null){
      val tableInfo = line.split("=")
      tableAttrMap += (tableInfo(0) -> tableInfo(1))
      line = bufferedReader.readLine()
    }
    bufferedReader.close()
  }

  init()


  def createTmpTable(tableName:String,partition:String):Unit={
    val startTime = System.currentTimeMillis()
    var sql = "create table if not exists mtmp_"+tableName+"_"+partition+" like "+tableName
    this.getJdbcTemplate.execute(sql)
    sql = "truncate table mtmp_"+tableName+"_"+partition
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql+":"+(System.currentTimeMillis() - startTime))
  }

  def moveDataToTmpTableAll(tableName:String,partition:String):Unit={
    val startTime = System.currentTimeMillis()
    val sql = "insert into mtmp_"+tableName+"_"+partition+" partition(yw="+partition+") select "+tableAttrMap(TableNameUtil.getTableType(tableName))+" from "+tableName+" where yw="+partition
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql+":"+(System.currentTimeMillis() - startTime))
  }

  def mergeDataAll(tableName:String,partition:String):Unit={
    val startTime = System.currentTimeMillis()
    val sql = "insert overwrite "+tableName+" partition(yw="+partition+") select "+tableAttrMap(TableNameUtil.getTableType(tableName))+" from mtmp_"+tableName+"_"+partition
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql+":"+(System.currentTimeMillis() - startTime))

  }

  def moveDataToTmpTableAttr(tableName:String,partition:String):Unit={
    val startTime = System.currentTimeMillis()
    val parArr = partition.split("_")
    val sql = "insert into mtmp_"+tableName+"_"+partition+" partition(eid="+parArr(0)+",yw="+parArr(1)+") select "+tableAttrMap(TableNameUtil.getTableType(tableName))+" from "+tableName+" where eid="+parArr(0)+" and yw="+parArr(1)
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql+":"+(System.currentTimeMillis() - startTime))
  }

  def mergeDataAttr(tableName:String,partition:String):Unit={
    val startTime = System.currentTimeMillis()
    val parArr = partition.split("_")
    val sql = "insert overwrite "+tableName+" partition(eid="+parArr(0)+",yw="+parArr(1)+") select "+tableAttrMap(TableNameUtil.getTableType(tableName))+" from mtmp_"+tableName+"_"+partition
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql+":"+(System.currentTimeMillis() - startTime))

  }

  def dropTable(tmpTable:String):Unit={
    val startTime = System.currentTimeMillis()
    val sql = "DROP TABLE IF EXISTS "+tmpTable
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql+":"+(System.currentTimeMillis() - startTime))

  }
}
