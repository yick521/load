package com.zhugeio.etl.load

import com.zhugeio.etl.load.service.LoadService
/**
  * Created by hanqi on 18-8-1.
  */
object LoadApp {
  def main(args: Array[String]): Unit = {
    LoadService.process()
  }
}
