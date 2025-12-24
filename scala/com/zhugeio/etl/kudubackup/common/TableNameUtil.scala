package com.zhugeio.etl.kudubackup.common

import java.util.regex.Pattern

/**
  * Created by hanqi on 17-3-28.
  */
object TableNameUtil {

  val B_USER = "b_user_"
  val B_DEVICE = "b_device_"
  val B_USER_PROPERTY="b_user_property_"
  val B_USER_PROPERTY_HISTORY = "b_user_property_history_"
  val B_USER_EVENT_ALL = "kudu_b_user_event_all_"
  val B_USER_EVENT_ATTR = "kudu_b_user_event_attr_"
  val B_USERID_MAPPING= "b_userid_mapping_"
  val COMPANY_USER_PROPERTY= "company_user_property_"

  def getTableType(tableName:String): String ={
    val pa = Pattern.compile("^(([a-z]+_)+).*$")
    val matcher = pa.matcher(tableName)
    if(matcher.matches()){
      if(matcher.group(1).startsWith(B_USER_EVENT_ALL)){
        return B_USER_EVENT_ALL
      }else if(matcher.group(1).startsWith(B_USER_EVENT_ATTR)){
        return B_USER_EVENT_ATTR
      }
      return matcher.group(1)
    }else{
      throw new RuntimeException("table name invalid,"+tableName)
    }
  }
}
