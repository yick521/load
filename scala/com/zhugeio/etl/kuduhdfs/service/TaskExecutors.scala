package com.zhugeio.etl.kuduhdfs.service

import java.util
import java.util.concurrent.{Callable, Executors, Future, ThreadPoolExecutor}

import com.zhugeio.etl.kuduhdfs.SubTask
import com.zhugeio.etl.kuduhdfs.dao.FrontDao
import com.zhugeio.etl.load.LoadConfig
import org.apache.log4j.Logger
import scala.collection.mutable.ArrayBuffer

/**
  * Created by hanqi on 17-2-28.
  */

object TaskExecutors {
  val exePoolSize = LoadConfig.getInt(LoadConfig.KUDUHDFS_EXEPOOLSIZE);

  val logger = Logger.getLogger(this.getClass)

  def processSubTasks(subTasks:Seq[SubTask]): Unit ={
          val subTaskIds = new util.ArrayList[String]()
          subTasks.foreach(t=>{
            subTaskIds.add(t.getSubTaskId)
          });

          if(subTaskIds.isEmpty){
            return;
          }

          val realSubTasks = FrontDao.getUnfinishedSubTaskByIds(subTaskIds);
          if(realSubTasks.isEmpty){
            return;
          }
          processSubTasksOneTime(realSubTasks)
  }

  def processSubTasksOneTime(subTasks:Set[SubTask]):Unit={
    val threadPoolExecutor = Executors.newFixedThreadPool(exePoolSize).asInstanceOf[ThreadPoolExecutor]
    val futures = new ArrayBuffer[Future[Object]]()
    val exceptionList:util.List[Exception] = new util.ArrayList[Exception]()

    subTasks.foreach(subTask =>{
      val callable = new Callable[Object] {
        override def call(): Object = {
          TaskRunner.runSubTask(subTask)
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
          logger.error("processSubTasksOneTime exception:",e)
          exceptionList.add(e)
        }
      }
    })
    threadPoolExecutor.shutdownNow()
    if(exceptionList.size() > 0 ){
      throw new RuntimeException("method:processSubTasks occurs "+exceptionList.size()+" exceptions.")
    }
  }
}
