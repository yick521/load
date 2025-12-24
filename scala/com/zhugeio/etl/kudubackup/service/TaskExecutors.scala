package com.zhugeio.etl.kudubackup.service

import java.util
import java.util.Comparator
import java.util.concurrent.{Callable, Executors, Future, ThreadPoolExecutor}
import com.zhugeio.etl.load.LoadConfig
import com.zhugeio.etl.kudubackup.Task
import com.zhugeio.etl.kudubackup.dao.FrontDao
import org.apache.log4j.Logger
import scala.collection.mutable.ArrayBuffer
import scala.collection.convert.decorateAsJava._
import scala.collection.convert.decorateAsScala._

/**
  * Created by hanqi on 17-2-28.
  */

object TaskExecutors {
  val threadPoolSize = LoadConfig.getInt(LoadConfig.KUDUBACKUP_POOLSIZE);

  val logger = Logger.getLogger(this.getClass)

  def processTasks(tasks:Seq[Task]): Unit ={

          val taskIds = new util.ArrayList[String]()
          tasks.foreach(t=>{
            taskIds.add(t.getTaskId)
          });

          if(taskIds.isEmpty){
            return;
          }

          val realTasks = FrontDao.getUnfinishedTaskByIds(taskIds);
          if(realTasks.isEmpty){
            return;
          }
          processTasksOneTime(realTasks)
  }

  def processTasksOneTime(tasks:util.List[Task]):Unit={
    val threadPoolExecutor = Executors.newFixedThreadPool(threadPoolSize).asInstanceOf[ThreadPoolExecutor]
    val exceptionList:util.List[Exception] = new util.ArrayList[Exception]()
    val futures = new ArrayBuffer[Future[Object]]()
    val taskSeq = tasks.asScala.toSeq
      taskSeq.foreach(task=>{
        val callable = new Callable[Object] {
          override def call(): Object = {
            TaskRunner.runTask(task)
            return "";
          }
        }
        futures += (threadPoolExecutor.submit(callable))
      })

    futures.foreach(future=>{
      try{
        future.get()
      }catch {
        case e:Exception => {
          logger.error("processTasksOneTime exception:",e)
          exceptionList.add(e)
        }
      }
    })
    threadPoolExecutor.shutdownNow()
    if(exceptionList.size() > 0 ){
      throw new RuntimeException("method:processTasks occurs "+exceptionList.size()+" exceptions.")
    }
  }
}
