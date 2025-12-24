package com.zhugeio.etl.anony.service

import java.util
import java.util.Comparator
import java.util.concurrent.{Callable, Executors, Future, ThreadPoolExecutor}
import com.zhugeio.etl.load.LoadConfig
import com.zhugeio.etl.anony.Task
import com.zhugeio.etl.anony.dao.FrontDao
import org.apache.log4j.Logger
import scala.collection.mutable.ArrayBuffer
import scala.collection.convert.decorateAsJava._

/**
  * Created by hanqi on 17-2-28.
  */

object TaskExecutors {
  val threadPoolSize = LoadConfig.getInt(LoadConfig.ANONY_POOLSIZE)

  val singleAppIds = LoadConfig.getProp(LoadConfig.ANONY_SINGLE_APPIDS, "-1").split(",").toSet



  val logger = Logger.getLogger(this.getClass)

  def processTasks(tasks: Seq[Task]): Unit = {
    val taskIds = new util.ArrayList[String]()
    tasks.foreach(t => {
      taskIds.add(t.getTaskId)
    });
    if (taskIds.isEmpty) {
      return;
    }
    val realTasks = FrontDao.getUnfinishedTaskByIds(taskIds);
    if (realTasks.isEmpty) {
      return;
    }
    processTasksOneTime(realTasks)
  }

  def processTasksOneTime(tasks: Set[Task]): Unit = {
    val threadPoolExecutor = Executors.newFixedThreadPool(threadPoolSize).asInstanceOf[ThreadPoolExecutor]
    val futures = new ArrayBuffer[Future[Object]]()
    val exceptionList: util.List[Exception] = new util.ArrayList[Exception]()
    var singleTask: Set[Task] = Set()
    tasks.foreach(task => {
      val callable = new Callable[Object] {
        override def call(): Object = {
          if (singleAppIds.contains(task.getAppId.toString)) {
            singleTask += task
          } else {
            TaskRunner.runTask(task)
          }
          ""
        }
      }
      futures += (threadPoolExecutor.submit(callable))
    })
    futures.foreach(future => {
      try {
        future.get()
      } catch {
        case e: Exception => {
          logger.error("processTasksOneTime exception:", e)
          exceptionList.add(e)
        }
      }
    })
    threadPoolExecutor.shutdownNow()
    if (null != singleTask) {
      singleTask.foreach(task => {
        TaskRunner.runTask(task)
      })
    }
    if (exceptionList.size() > 0) {
      throw new RuntimeException("method:processTasks occurs " + exceptionList.size() + " exceptions.")
    }
  }
}
