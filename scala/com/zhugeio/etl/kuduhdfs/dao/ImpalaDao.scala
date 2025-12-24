package com.zhugeio.etl.kuduhdfs.dao

import java.io.{BufferedReader, InputStreamReader}
import java.util
import com.zhugeio.etl.load.commons.Datasource
import org.apache.log4j.Logger
import org.springframework.jdbc.core.support.JdbcDaoSupport
import org.apache.commons.lang.StringUtils
import com.zhugeio.etl.kuduhdfs.common.MapFormatUtil
import org.springframework.jdbc.UncategorizedSQLException

import java.util.function.Consumer
import scala.collection.convert.decorateAsScala._
import scala.collection.mutable

/**
  * Created by hanqi on 17-3-29.
  */
object ImpalaDao extends JdbcDaoSupport {

  val logger1 = Logger.getLogger(this.getClass)
  this.setDataSource(Datasource.impalaDS)
  val repeatNumber = 200000
  private val eventAllUniqFields = Array[Object]("zg_id", "session_id", "uuid", "event_id", "begin_date", "begin_time_id")
  private val eventAttrUniqFields = Array[Object]("zg_id", "session_id", "uuid", "event_id", "begin_date", "begin_time_id")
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

  def handleEventAll(kuduTable: String, hdfsTable: String, needCheck: Boolean, beginPartition: String, endPartition: String, deleFlag: Boolean): Unit = {
    val beginMills = System.currentTimeMillis

    if (needCheck) {
      val total = getRepeatNumber(hdfsTable, kuduTable, beginPartition, endPartition)
      val tmp_total = getExternalNumber(hdfsTable, kuduTable, beginPartition, endPartition)
      if (isRepeated(total, tmp_total)) {
        val checkTime = System.currentTimeMillis()
        logger.info("handleEventAll:needCheck:" + hdfsTable + "," + (checkTime - beginMills))
        if (deleFlag) {
          deleteAllKudu(kuduTable, beginPartition, endPartition)
        }
        logger.info("handleEventAll:after check delete:" + kuduTable + "," + (System.currentTimeMillis() - checkTime))
        return
      }
    }
    val checkTime = System.currentTimeMillis()
    logger.info("handleEventAll:needCheck1:" + hdfsTable + "," + (checkTime - beginMills))
    if(beginPartition.equals(endPartition)){
      //静态分区插入
      moveKuduToHDFSAllStaticPartition(kuduTable, hdfsTable, beginPartition)
    }else{
      //动态分区插入
      moveKuduToHDFSAll(kuduTable, hdfsTable, beginPartition, endPartition)
    }
    val moveTime = System.currentTimeMillis()
    logger.info("handleEventAll:moveKuduToHDFS:" + hdfsTable + "," + (moveTime - checkTime))
    if (deleFlag) {
      deleteAllKudu(kuduTable, beginPartition, endPartition)
    }
    logger.info("handleEventAll:deleteKudu:" + hdfsTable + "," + (System.currentTimeMillis - moveTime))
  }

  def handleEventAttr(kuduTable: String, hdfsTable: String, needCheck: Boolean, beginPartition: String, endPartition: String, deleFlag: Boolean): Unit = {
    val beginMills = System.currentTimeMillis

    if (needCheck) {
      val total = getRepeatNumber(hdfsTable, kuduTable, beginPartition, endPartition)
      val tmp_total = getExternalNumber(hdfsTable, kuduTable, beginPartition, endPartition)
      if (isRepeated(total, tmp_total)) {
        val checkTime = System.currentTimeMillis()
        logger.info("handleEventAttr:needCheck:" + hdfsTable + "," + (checkTime - beginMills))
        if (deleFlag) {
          deleteAttrKudu(kuduTable, beginPartition, endPartition)
        }
        logger.info("handleEventAttr:after check delete:" + kuduTable + "," + (System.currentTimeMillis() - checkTime))
        return
      }
    }
    val checkTime = System.currentTimeMillis()
    logger.info("handleEventAttr:needCheck1:" + hdfsTable + "," + (checkTime - beginMills))
    if(beginPartition.equals(endPartition)){
      //静态插入分区
      moveKuduToHDFSAttrStaticPartition(kuduTable, hdfsTable, beginPartition)
    }else{
      //动态插入分区
      moveKuduToHDFSAttr(kuduTable, hdfsTable, beginPartition, endPartition)
    }

    val moveTime = System.currentTimeMillis()
    logger.info("handleEventAttr:moveKuduToHDFS:" + hdfsTable + "," + (moveTime - checkTime))
    if (deleFlag) {
      deleteAttrKudu(kuduTable, beginPartition, endPartition)
    }
    logger.info("handleEventAttr:deleteKudu:" + hdfsTable + "," + (System.currentTimeMillis - moveTime))
  }

  def moveKuduToHDFSAttr(kuduTable: String, hdfsTable: String, beginPartition: String, endPartition: String): Unit = {
    val bs = beginPartition.split("\\+")
    val beginEid = bs(0)
    val beginYw = bs(1)
    val es = endPartition.split("\\+")
    val endEid = es(0)
    val endYw = es(1)
    val sql = "insert into " + hdfsTable + " partition(eid,yw) select * from " + kuduTable + " where (case when eid = " + beginEid + " and yw >= " + beginYw + " then 1 when eid = " + endEid + " and yw <= " + endYw + " then 1 else 0 end) = 1 or (eid > " + beginEid + " and eid < " + endEid + " )"
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql)
  }

  def moveKuduToHDFSAttrStaticPartition(kuduTable: String, hdfsTable: String, beginPartition: String): Unit = {
    val bs = beginPartition.split("\\+")
    val beginEid = bs(0)
    val beginYw = bs(1)
    val sql = "insert into " + hdfsTable + " partition(eid="+beginEid+",yw="+beginYw+") select zg_id,session_id,uuid,event_id,begin_date,begin_time_id,device_id,user_id,event_name,begin_day_id,platform,network,mccmnc,useragent,website,current_url,referrer_url,channel,app_version,ip,ip_str,country,area,city,os,ov,bs,bv,utm_source,utm_medium,utm_campaign,utm_content,utm_term,duration,utc_date,attr1,attr2,attr3,attr4,attr5,cus1,cus2,cus3,cus4,cus5,cus6,cus7,cus8,cus9,cus10,cus11,cus12,cus13,cus14,cus15,cus16,cus17,cus18,cus19,cus20,cus21,cus22,cus23,cus24,cus25,cus26,cus27,cus28,cus29,cus30,cus31,cus32,cus33,cus34,cus35,cus36,cus37,cus38,cus39,cus40,cus41,cus42,cus43,cus44,cus45,cus46,cus47,cus48,cus49,cus50,cus51,cus52,cus53,cus54,cus55,cus56,cus57,cus58,cus59,cus60,cus61,cus62,cus63,cus64,cus65,cus66,cus67,cus68,cus69,cus70,cus71,cus72,cus73,cus74,cus75,cus76,cus77,cus78,cus79,cus80,cus81,cus82,cus83,cus84,cus85,cus86,cus87,cus88,cus89,cus90,cus91,cus92,cus93,cus94,cus95,cus96,cus97,cus98,cus99,cus100,type1,type2,type3,type4,type5,type6,type7,type8,type9,type10,type11,type12,type13,type14,type15,type16,type17,type18,type19,type20,type21,type22,type23,type24,type25,type26,type27,type28,type29,type30,type31,type32,type33,type34,type35,type36,type37,type38,type39,type40,type41,type42,type43,type44,type45,type46,type47,type48,type49,type50,type51,type52,type53,type54,type55,type56,type57,type58,type59,type60,type61,type62,type63,type64,type65,type66,type67,type68,type69,type70,type71,type72,type73,type74,type75,type76,type77,type78,type79,type80,type81,type82,type83,type84,type85,type86,type87,type88,type89,type90,type91,type92,type93,type94,type95,type96,type97,type98,type99,type100 from " + kuduTable + " where  eid = " + beginEid + " and yw = " + beginYw
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql)
  }

  def moveKuduToHDFSAll(kuduTable: String, hdfsTable: String, beginPartition: String, endPartition: String): Unit = {
    val sql = "insert into " + hdfsTable + " partition(yw) select * from " + kuduTable + " where yw >=" + beginPartition + " and yw <=" + endPartition
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql)
  }
  def moveKuduToHDFSAllStaticPartition(kuduTable: String, hdfsTable: String, beginPartition: String): Unit = {
    val sql = "insert into " + hdfsTable + " partition(yw="+beginPartition+") select zg_id,session_id,uuid,event_id,begin_date,begin_time_id,device_id,user_id,event_name,begin_day_id,platform,network,mccmnc,useragent,website,current_url,referrer_url,channel,app_version,ip,ip_str,country,area,city,os,ov,bs,bv,utm_source,utm_medium,utm_campaign,utm_content,utm_term,duration,utc_date,attr1,attr2,attr3,attr4,attr5 from " + kuduTable + " where yw =" + beginPartition
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql)
  }
  def deleteAllKudu(kuduTable: String, beginPartition: String, endPartition: String): Unit = {
    var sql = "delete from " + kuduTable + " where yw >= " + beginPartition + " and yw <= " + endPartition
    if(beginPartition.equals(endPartition)){
      sql="delete from " + kuduTable + " where  yw = " + beginPartition
    }
    logger1.info(sql)
    this.getJdbcTemplate.execute(sql)
  }

  def deleteAttrKudu(kuduTable: String, beginPartition: String, endPartition: String): Unit = {
    val bs = beginPartition.split("\\+")
    val beginEid = bs(0)
    val beginYw = bs(1)
    val es = endPartition.split("\\+")
    val endEid = es(0)
    val endYw = es(1)
    var sql = "delete from " + kuduTable + " where (case when eid = " + beginEid + " and yw >= " + beginYw + " then 1 when eid = " + endEid + " and yw <= " + endYw + " then 1 else 0 end) = 1 or (eid > " + beginEid + " and eid < " + endEid + " )"
    if(beginPartition.equals(endPartition)){
      sql="delete from " + kuduTable + " where  eid = " + beginEid + " and yw = " + beginYw
    }

    logger1.info(sql)
    this.getJdbcTemplate.execute(sql)
  }

  def getRepeatNumber(hdfsTable: String, kuduTable: String, beginPartition: String, endPartition: String): Integer = {
    //val sql = "select count(*) from {table}  join (select {uniqFields} from {externalTable} limit {repeatNumber}) b on {strfields}"
    var sql = ""

    var uniqFields: Array[Object] = null

    if (kuduTable.startsWith("kudu_b_user_event_all_")) {
      uniqFields = eventAllUniqFields
      //sql = "select count(*) from {table}  join (select {uniqFields} from {externalTable} where yw >= "+beginPartition+" and yw <="+endPartition+" limit {repeatNumber}) b on {strfields}"
      sql = "with b as ( SELECT zg_id, session_id, uuid, event_id, begin_date, begin_time_id, yw FROM {externalTable} WHERE yw >= " + beginPartition + " and yw <=" + endPartition + " LIMIT {repeatNumber} ) SELECT count(*) FROM {table} join (select yw from b group by yw) t3 on {table}.yw = t3.yw join b ON {strfields}"
    } else {
      uniqFields = eventAttrUniqFields
      val bs = beginPartition.split("\\+")
      val beginEid = bs(0)
      val beginYw = bs(1)
      val es = endPartition.split("\\+")
      val endEid = es(0)
      val endYw = es(1)
      sql = "with b as ( SELECT zg_id, session_id, uuid, event_id, begin_date, begin_time_id, eid, yw FROM {externalTable} WHERE (case when eid = " + beginEid + " and yw >= " + beginYw + " then 1 when eid = " + endEid + " and yw <= " + endYw + " then 1 else 0 end) = 1 or (eid > " + beginEid + " and eid < " + endEid + " ) LIMIT {repeatNumber} ) SELECT count(*) FROM {table} join (select eid,yw from b group by eid,yw) t3 on {table}.yw = t3.yw and {table}.eid = t3.eid JOIN b ON {strfields}"
    }

    var strfields: String = ""
    for (i <- uniqFields.indices) {
      if (i == 0) strfields = hdfsTable + "." + uniqFields(i) + "=b." + uniqFields(i)
      else strfields += " and " + hdfsTable + "." + uniqFields(i) + "=b." + uniqFields(i)
    }

    val uniqFieldString = StringUtils.join(uniqFields, ",")
    val info = new util.HashMap[String, Object]()
    info.put("table", hdfsTable)
    info.put("uniqFields", uniqFieldString)
    info.put("externalTable", kuduTable)
    info.put("repeatNumber", this.repeatNumber.toString)
    info.put("strfields", strfields)
    val sqlResult = MapFormatUtil.format(sql, info)
    logger1.info(sqlResult)
    this.getJdbcTemplate.queryForObject(sqlResult, classOf[Integer])
  }

  def getExternalNumber(hdfsTable: String, kuduTable: String, beginPartition: String, endPartition: String): Integer = {
    var sql = ""
    if (kuduTable.startsWith("kudu_b_user_event_all_")) {
      sql = "select count(*) from " + kuduTable + " where yw >=" + beginPartition + " and yw <=" + endPartition
    } else {
      val bs = beginPartition.split("\\+")
      val beginEid = bs(0)
      val beginYw = bs(1)
      val es = endPartition.split("\\+")
      val endEid = es(0)
      val endYw = es(1)
      sql = "select count(*) from " + kuduTable + " " +
        "where (case when eid = " + beginEid + " and yw >= " + beginYw + " then 1 when eid = " + endEid + " and yw <= " + endYw + " then 1 else 0 end) = 1 " +
        "or (eid > " + beginEid + " and eid < " + endEid + " )"
    }
    logger1.info(sql)
    this.getJdbcTemplate.queryForObject(sql, classOf[Integer])
  }

  def isRepeated(total: Integer, tmp_total: Integer): Boolean = if (total >= Math.min(tmp_total, repeatNumber)) true
  else false

  def getYWs(tableName: String): mutable.Buffer[Object] = {
    val sql = "select yw from " + tableName + " group by yw order by yw"
    logger1.info(sql)
    val list = this.getJdbcTemplate.queryForList(sql, classOf[Object])
    list.asScala
  }

  def getEidYWs(tableName: String): mutable.Buffer[Object] = {
    val sql = "select concat(cast(eid as string),'+',cast(yw as string)) from " + tableName + " group by eid,yw order by eid,yw"
    logger1.info(sql)
    val list = this.getJdbcTemplate.queryForList(sql, classOf[Object])
    list.asScala
  }

  def dropTable(kuduTable: String): Unit = {
    val sql = "DROP TABLE IF EXISTS " + kuduTable
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql)
  }

  def createEventAll(kuduTable: String): Unit = {
    val map: util.Map[String, Object] = new util.HashMap[String, Object]()
    map.put("kudu_event_all", kuduTable)
    val sql = MapFormatUtil.format(eventAll, map)
    this.getJdbcTemplate.execute(sql)
    isSuccessAll(kuduTable)
    logger1.info(sql)
  }

  def createEventAttr(kuduTable: String): Unit = {
    val map: util.Map[String, Object] = new util.HashMap[String, Object]()
    map.put("kudu_event_attr", kuduTable)
    val sql = MapFormatUtil.format(eventAttr, map)
    this.getJdbcTemplate.execute(sql)
    isSuccessAttr(kuduTable)
    logger1.info(sql)
  }

  def querySQL(sql: String) = {
    this.getJdbcTemplate.queryForList(sql)
  }

  def executeSQL(sql: String): Unit = {
    this.getJdbcTemplate.execute(sql)
  }

  def isSuccessAll(kuduTable: String): Unit = {
    var is = false
    try {
      querySQL("select 1 from " + kuduTable + " limit 1 ")
    } catch {
      case e: UncategorizedSQLException => {
        ImpalaDao.executeSQL("drop table if exists " + kuduTable)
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
        ImpalaDao.executeSQL("drop table if exists " + kuduTable)
        is = true
      }
    }
    if (is) {
      createEventAttr(kuduTable)
      isSuccessAttr(kuduTable)
    }
  }


}
