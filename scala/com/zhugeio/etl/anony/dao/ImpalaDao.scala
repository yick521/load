package com.zhugeio.etl.anony.dao

import java.util

import com.zhugeio.etl.load.commons.Datasource
import org.apache.log4j.Logger
import org.springframework.jdbc.core.support.JdbcDaoSupport
import org.apache.commons.lang.StringUtils
import com.zhugeio.etl.anony.common.MapFormatUtil

/**
  * Created by hanqi on 17-3-29.
  */
object ImpalaDao extends JdbcDaoSupport {

  val logger1 = Logger.getLogger(this.getClass)
  this.setDataSource(Datasource.impalaDS)

  def createBUserAnonymousZGIDTable(tableName: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "create table IF NOT EXISTS " + tableName + "(device_id bigint,zg_id_annoy bigint,zg_id_identify bigint) stored as textfile"
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def truncateTable(tableName: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "truncate table " + tableName
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def ifExists(tableName: String): Boolean = {
    val beginTime = System.currentTimeMillis()
    val sql = "show tables like '" + tableName + "'";
    var ifE = false
    var table = ""
    try {
      table = this.getJdbcTemplate.queryForObject(sql, classOf[String])
    } catch {
      case e: Exception => {
        logger1.error("ifExists error   ", e, "sql  ", sql)
      }
    }
    if (null != table && !"".equals(table)) {
      ifE = true
    }
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
    ifE
  }

  def getBUserAnonymousZGID(bUserAnonymousTable: String, bUserTable: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "insert into " + bUserAnonymousTable + " select a.device_id,a.zg_id,b.zg_id from " + bUserTable + " a join (select device_id,min(zg_id) as zg_id from " + bUserTable + " where user_id is not null group by device_id) b on a.device_id = b.device_id where a.user_id is null"
    this.getJdbcTemplate.update(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def createBUserHasEventTable(tableName: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "create table IF NOT EXISTS " + tableName + " (device_id bigint,zg_id bigint) stored as textfile"
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def getHasEventZGID(bUserHasEventTable: String, HdfsBUserEventAll: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "insert into " + bUserHasEventTable + " select device_id,zg_id from " + HdfsBUserEventAll + " group by device_id,zg_id"
    this.getJdbcTemplate.update(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def createBUserDeleteTable(tableName: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "create table IF NOT EXISTS " + tableName + "(device_id bigint,zg_id_annoy bigint,zg_id_identify bigint) stored as textfile"
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def getBUserDeleteZGID(bUserDeleteTable: String, bUserAnonymousTable: String, bUserHasEventTable: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "insert into " + bUserDeleteTable + " select a.* from " + bUserAnonymousTable + " a left join " + bUserHasEventTable + " b on a.device_id = b.device_id and a.zg_id_annoy = b.zg_id where b.zg_id is null;"
    this.getJdbcTemplate.update(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def computeTableInfo(tableName: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "compute stats " + tableName
    this.getJdbcTemplate.execute(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def getKuduEventAllZGID(oldKuduTableName: String, BUserDeleteTableName: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "insert into " + oldKuduTableName + " select b.zg_id_identify,a.session_id,a.uuid,a.event_id,a.begin_date,a.begin_time_id,a.device_id,a.user_id,a.event_name,a.begin_day_id,a.platform,a.network,a.mccmnc,a.useragent,a.website,a.current_url,a.referrer_url,a.channel,a.app_version,a.ip,a.ip_str,a.country,a.area,a.city,a.os,a.ov,a.bs,a.bv,a.utm_source,a.utm_medium,a.utm_campaign,a.utm_content,a.utm_term,a.duration,a.utc_date,a.attr1,a.attr2,a.attr3,a.attr4,concat(cast(b.zg_id_identify as string),'_',cast(a.session_id as string)),a.yw from " + oldKuduTableName + " a join " + BUserDeleteTableName + " b on a.device_id = b.device_id and a.zg_id = b.zg_id_annoy"
    this.getJdbcTemplate.update(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def deleteKuduEventAllZGID(oldKuduTableName: String, BUserDeleteTableName: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "delete a from " + oldKuduTableName + " a join " + BUserDeleteTableName + " b on a.device_id = b.device_id and a.zg_id = b.zg_id_annoy"
    this.getJdbcTemplate.update(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def getKuduEventAttrZGID(oldKuduTableName: String, BUserDeleteTableName: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "insert into " + oldKuduTableName +
      " select b.zg_id_identify,a.session_id,a.uuid,a.event_id,a.begin_date,a.begin_time_id,a.device_id,a.user_id,a.event_name,a.begin_day_id,a.platform,a.network,a.mccmnc,a.useragent,a.website,a.current_url,a.referrer_url,a.channel,a.app_version,a.ip,a.ip_str,a.country,a.area,a.city,a.os,a.ov,a.bs,a.bv,a.utm_source,a.utm_medium,a.utm_campaign,a.utm_content,a.utm_term,a.duration,a.utc_date,a.attr1,a.attr2,a.attr3,a.attr4,concat(cast(b.zg_id_identify as string),'_',cast(a.session_id as string)),a.cus1,a.cus2,a.cus3,a.cus4,a.cus5,a.cus6,a.cus7,a.cus8,a.cus9,a.cus10,a.cus11,a.cus12,a.cus13,a.cus14,a.cus15,a.cus16,a.cus17,a.cus18,a.cus19,a.cus20,a.cus21,a.cus22,a.cus23,a.cus24,a.cus25,a.cus26,a.cus27,a.cus28,a.cus29,a.cus30,a.cus31,a.cus32,a.cus33,a.cus34,a.cus35,a.cus36,a.cus37,a.cus38,a.cus39,a.cus40,a.cus41,a.cus42,a.cus43,a.cus44,a.cus45,a.cus46,a.cus47,a.cus48,a.cus49,a.cus50,a.cus51,a.cus52,a.cus53,a.cus54,a.cus55,a.cus56,a.cus57,a.cus58,a.cus59,a.cus60,a.cus61,a.cus62,a.cus63,a.cus64,a.cus65,a.cus66,a.cus67,a.cus68,a.cus69,a.cus70,a.cus71,a.cus72,a.cus73,a.cus74,a.cus75,a.cus76,a.cus77,a.cus78,a.cus79,a.cus80,a.cus81,a.cus82,a.cus83,a.cus84,a.cus85,a.cus86,a.cus87,a.cus88,a.cus89,a.cus90,a.cus91,a.cus92,a.cus93,a.cus94,a.cus95,a.cus96,a.cus97,a.cus98,a.cus99,a.cus100,a.type1,a.type2,a.type3,a.type4,a.type5,a.type6,a.type7,a.type8,a.type9,a.type10,a.type11,a.type12,a.type13,a.type14,a.type15,a.type16,a.type17,a.type18,a.type19,a.type20,a.type21,a.type22,a.type23,a.type24,a.type25,a.type26,a.type27,a.type28,a.type29,a.type30,a.type31,a.type32,a.type33,a.type34,a.type35,a.type36,a.type37,a.type38,a.type39,a.type40,a.type41,a.type42,a.type43,a.type44,a.type45,a.type46,a.type47,a.type48,a.type49,a.type50,a.type51,a.type52,a.type53,a.type54,a.type55,a.type56,a.type57,a.type58,a.type59,a.type60,a.type61,a.type62,a.type63,a.type64,a.type65,a.type66,a.type67,a.type68,a.type69,a.type70,a.type71,a.type72,a.type73,a.type74,a.type75,a.type76,a.type77,a.type78,a.type79,a.type80,a.type81,a.type82,a.type83,a.type84,a.type85,a.type86,a.type87,a.type88,a.type89,a.type90,a.type91,a.type92,a.type93,a.type94,a.type95,a.type96,a.type97,a.type98,a.type99,a.type100,a.eid,a.yw " +
      "from " + oldKuduTableName + " a join " + BUserDeleteTableName + " b" +
      " on a.device_id = b.device_id and a.zg_id = b.zg_id_annoy;"
    this.getJdbcTemplate.update(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def deleteKuduEventAttrZGID(oldKuduTableName: String, BUserDeleteTableName: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "delete a from " + oldKuduTableName + " a join " + BUserDeleteTableName + " b on a.device_id = b.device_id and a.zg_id = b.zg_id_annoy"
    this.getJdbcTemplate.update(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def deleteBUserAnonymous(bUserTable: String, bUserDeleteTable: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "delete a from " + bUserTable + " a join " + bUserDeleteTable + " b on a.device_id = b.device_id and a.zg_id = b.zg_id_annoy"
    this.getJdbcTemplate.update(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }

  def insertHasEvent(oldKuduTableName: String, BUserDeleteTableName: String): Unit = {
    val beginTime = System.currentTimeMillis()
    val sql = "insert into " + oldKuduTableName +
      " select b.zg_id_identify,a.session_id,a.uuid,a.event_id,a.begin_date,a.begin_time_id,a.device_id,a.user_id,a.event_name,a.begin_day_id,a.platform,a.network,a.mccmnc,a.useragent,a.website,a.current_url,a.referrer_url,a.channel,a.app_version,a.ip,a.ip_str,a.country,a.area,a.city,a.os,a.ov,a.bs,a.bv,a.utm_source,a.utm_medium,a.utm_campaign,a.utm_content,a.utm_term,a.duration,a.utc_date,a.attr1,a.attr2,a.attr3,a.attr4,concat(cast(b.zg_id_identify as string),'_',cast(a.session_id as string)),a.cus1,a.cus2,a.cus3,a.cus4,a.cus5,a.cus6,a.cus7,a.cus8,a.cus9,a.cus10,a.cus11,a.cus12,a.cus13,a.cus14,a.cus15,a.cus16,a.cus17,a.cus18,a.cus19,a.cus20,a.cus21,a.cus22,a.cus23,a.cus24,a.cus25,a.cus26,a.cus27,a.cus28,a.cus29,a.cus30,a.cus31,a.cus32,a.cus33,a.cus34,a.cus35,a.cus36,a.cus37,a.cus38,a.cus39,a.cus40,a.cus41,a.cus42,a.cus43,a.cus44,a.cus45,a.cus46,a.cus47,a.cus48,a.cus49,a.cus50,a.cus51,a.cus52,a.cus53,a.cus54,a.cus55,a.cus56,a.cus57,a.cus58,a.cus59,a.cus60,a.cus61,a.cus62,a.cus63,a.cus64,a.cus65,a.cus66,a.cus67,a.cus68,a.cus69,a.cus70,a.cus71,a.cus72,a.cus73,a.cus74,a.cus75,a.cus76,a.cus77,a.cus78,a.cus79,a.cus80,a.cus81,a.cus82,a.cus83,a.cus84,a.cus85,a.cus86,a.cus87,a.cus88,a.cus89,a.cus90,a.cus91,a.cus92,a.cus93,a.cus94,a.cus95,a.cus96,a.cus97,a.cus98,a.cus99,a.cus100,a.type1,a.type2,a.type3,a.type4,a.type5,a.type6,a.type7,a.type8,a.type9,a.type10,a.type11,a.type12,a.type13,a.type14,a.type15,a.type16,a.type17,a.type18,a.type19,a.type20,a.type21,a.type22,a.type23,a.type24,a.type25,a.type26,a.type27,a.type28,a.type29,a.type30,a.type31,a.type32,a.type33,a.type34,a.type35,a.type36,a.type37,a.type38,a.type39,a.type40,a.type41,a.type42,a.type43,a.type44,a.type45,a.type46,a.type47,a.type48,a.type49,a.type50,a.type51,a.type52,a.type53,a.type54,a.type55,a.type56,a.type57,a.type58,a.type59,a.type60,a.type61,a.type62,a.type63,a.type64,a.type65,a.type66,a.type67,a.type68,a.type69,a.type70,a.type71,a.type72,a.type73,a.type74,a.type75,a.type76,a.type77,a.type78,a.type79,a.type80,a.type81,a.type82,a.type83,a.type84,a.type85,a.type86,a.type87,a.type88,a.type89,a.type90,a.type91,a.type92,a.type93,a.type94,a.type95,a.type96,a.type97,a.type98,a.type99,a.type100,a.eid,a.yw " +
      "from " + oldKuduTableName + " a join " + BUserDeleteTableName + " b" +
      " on a.device_id = b.device_id and a.zg_id = b.zg_id_annoy;"
    this.getJdbcTemplate.update(sql)
    logger1.info(sql + ":total time:" + (System.currentTimeMillis() - beginTime))
  }


}
