package com.zhugeio.etl.anony.service

import com.zhugeio.etl.anony.Task

/**
  * Created by hanqi on 18-1-11.
  */
trait TaskStepRunner {
  def runTaskStep(task:Task);
}