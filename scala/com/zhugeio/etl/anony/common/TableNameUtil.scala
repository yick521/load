package com.zhugeio.etl.anonymity.common

import java.util.regex.Pattern

/**
  * Created by ziwudeng on 1/7/17.
  */
object TableNameUtil {

  val B_USER = "b_user_"
  val B_DEVICE = "b_device_"
  val B_USER_PROPERTY="b_user_property_"
  val B_USER_PROPERTY_HISTORY = "b_user_property_history_"
  val KUDU_B_USER_EVENT_ALL = "kudu_b_user_event_all_"
  val KUDU_B_USER_EVENT_ATTR = "kudu_b_user_event_attr_"

  def getTableType(tableName:String): String ={
     val pa = Pattern.compile("^(([a-z]+_)+).*$")
     val matcher = pa.matcher(tableName)
     if(matcher.matches()){
       return matcher.group(1)
     }else{
       throw new RuntimeException("table name invalid,"+tableName)
     }
  }

}
