package com.zhugeio.etl.kuduhdfs.dao

import com.zhugeio.etl.load.LoadConfig
import org.apache.log4j.Logger
import org.apache.kudu.ColumnSchema
import org.apache.kudu.Schema
import org.apache.kudu.Type
import org.apache.kudu.client._

object KuduDao {

  val logger1 = Logger.getLogger(this.getClass)

  def dropTable(kuduTable:String):Unit={
    val kuduMaster:String = LoadConfig.getProp(LoadConfig.KUDU_MASTER)
    val client:KuduClient = new KuduClient.KuduClientBuilder(kuduMaster).build

    try{
      client.deleteTable(kuduTable)
    }catch{
      case e:Exception => {
        logger1.warn("kudu table has deleted by impala.")
      }
    }finally{
      client.shutdown()
    }
    logger1.info("Drop table:"+kuduTable+" in kudu api.")
  }
}
