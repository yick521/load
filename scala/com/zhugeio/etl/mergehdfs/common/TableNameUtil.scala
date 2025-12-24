package com.zhugeio.etl.mergehdfs.common

import java.util.regex.Pattern

/**
  * Created by hanqi on 17-6-6.
  */
object TableNameUtil {
  val B_USER = "b_user_"
  val B_DEVICE = "b_device_"
  val B_USER_PROPERTY = "b_user_property_"
  val B_USER_PROPERTY_HISTORY = "b_user_property_history_"
  val B_USER_EVENT_ALL = "hdfs_b_user_event_all_"
  val B_USER_EVENT_ATTR = "hdfs_b_user_event_attr_"

  def getTableType(tableName: String): String = {
    val pa = Pattern.compile("^(([a-z]+_)+).*$")
    val matcher = pa.matcher(tableName)
    if (matcher.matches()) {
      matcher.group(1)
    } else {
      throw new RuntimeException("table name invalid," + tableName)
    }
  }
}
