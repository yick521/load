package com.zhugeio.etl.load.commons

import cn.hutool.core.util.{CharsetUtil, HexUtil}
import cn.hutool.crypto.SmUtil

import java.util.Properties
import com.mchange.v2.c3p0.ComboPooledDataSource
import com.zhugeio.etl.load.LoadConfig

import javax.sql._

/**
  * Created by ziwudeng on 9/12/16.
  */

object Datasource {

  val front = get(LoadConfig.FRONT_DB_FILE, "front_db")

  var impalaDS = getImpalaDataSource(LoadConfig.IMPALA_DB_FILE, "impala_db")

  def get(propertyFile: String, dbPrefix: String): DataSource = {
    val properties = new Properties()
    properties.load(this.getClass.getClassLoader.getResourceAsStream(propertyFile))
    val ds = new ComboPooledDataSource
    ds.setDriverClass(properties.getProperty(dbPrefix + ".driverClass"));
    ds.setJdbcUrl(properties.getProperty(dbPrefix + ".url"));
    ds.setUser(properties.getProperty(dbPrefix + ".username"));
    var password = properties.getProperty(dbPrefix + ".password")
    val etype = LoadConfig.getProp(LoadConfig.ENCRYPTION_TYPE, "0").toInt
    if (etype == 2) {
      val sm4Key = LoadConfig.readFile(LoadConfig.getProp(LoadConfig.SM4_PRIKEY_PATH))
      val sm4 = SmUtil.sm4(HexUtil.decodeHex(sm4Key))
      password = sm4.decryptStr(password, CharsetUtil.CHARSET_UTF_8)
    }
    ds.setPassword(password)
    ds.setMinPoolSize(java.lang.Integer.parseInt(properties.getProperty(dbPrefix + ".minPoolSize")));
    ds.setMaxPoolSize(java.lang.Integer.parseInt(properties.getProperty(dbPrefix + ".maxPoolSize")));
    ds.setPreferredTestQuery(properties.getProperty(dbPrefix + ".testQuery"));
    ds.setMaxIdleTime(25000);
    ds.setTestConnectionOnCheckout(true);
    ds.getConnection.close()
    println(s"init db success:${propertyFile}:${dbPrefix}")
    ds
  }

  def getImpalaDataSource(propertyFile: String, dbPrefix: String): DataSource = {
    val properties = new Properties()
    properties.load(this.getClass.getClassLoader.getResourceAsStream(propertyFile))
    val ds = new ComboPooledDataSource
    ds.setDriverClass(properties.getProperty(dbPrefix + ".driverClass"))
    ds.setJdbcUrl(properties.getProperty(dbPrefix + ".url"))
    ds.setPreferredTestQuery(properties.getProperty(dbPrefix + ".testQuery"))
    //ds.setMaxIdleTime(25000);
    ds.setMaxIdleTime(120)
    ds.setTestConnectionOnCheckout(true)
    ds.getConnection.close()
    println(s"init db success:${propertyFile}:${dbPrefix}")
    ds
  }

}