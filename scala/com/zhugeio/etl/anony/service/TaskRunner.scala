package com.zhugeio.etl.anony.service

import java.util
import org.apache.log4j.Logger
import com.zhugeio.etl.anony.{Task, TaskStep}
import com.zhugeio.etl.anony.dao.{FrontDao, ImpalaDao}
import com.zhugeio.etl.load.LoadConfig
import com.zhugeio.etl.load.service.LoadService

/**
  * Created by hanqi on 17-2-28.
  */
object TaskRunner {

  val logger = Logger.getLogger(this.getClass);

  var taskStepList: util.ArrayList[TaskStepRunner] = new util.ArrayList[TaskStepRunner](9)

  val blackAppIds = LoadConfig.getProp(LoadConfig.ANONY_BLACK_APPIDS, "-1").split(",").toSet


  val TASK_FINISHED_STATUS: Int = 9

  def runTask(task: Task): Unit = {
    if (FrontDao.isTaskFinish(task.getTaskId)) {
      logger.info("task already finished:" + task.getTaskId);
      return;
    }
    handleDB(task)
  }

  def handleDB(task: Task): Unit = {
    val taskId = task.getTaskId
    val stepNum = FrontDao.getStepNum(taskId)
    if (stepNum == TASK_FINISHED_STATUS || blackAppIds.contains(task.getAppId.toString)) {
      FrontDao.updateTaskStatus(Task.TASK_SUCCESS, task)
    } else {
      logger.info("execute from stepNum:" + stepNum)
      val beginTime = System.currentTimeMillis()
      for (i <- stepNum.toInt until 9) {
        taskStepList.get(i).runTaskStep(task)
      }
      logger.info("total time:" + (System.currentTimeMillis() - beginTime))
    }
  }

  def getBUserAnonymousZGID(task: Task): Unit = {
    val appId = task.getAppId
    ImpalaDao.createBUserAnonymousZGIDTable("b_user_no_use_annoy_" + appId)
    ImpalaDao.truncateTable("b_user_no_use_annoy_" + appId)
    ImpalaDao.getBUserAnonymousZGID("b_user_no_use_annoy_" + appId, "b_user_" + appId)
    FrontDao.insertFinishedTaskStep(task, TaskStep.NO_USE_ANONY, "get_b_user_no_use_annoy_zgid")
  }

  def getHasEventZGID(task: Task): Unit = {
    val appId = task.getAppId
    //todo 1. 表是否存在
    if (!ImpalaDao.ifExists("b_user_has_event_" + appId)) {
      ImpalaDao.createBUserHasEventTable("b_user_has_event_" + appId)
      ImpalaDao.truncateTable("b_user_has_event_" + appId)
      ImpalaDao.getHasEventZGID("b_user_has_event_" + appId, "hdfs_b_user_event_all_" + appId)
    }
    FrontDao.insertFinishedTaskStep(task, TaskStep.B_USER_HAS_EVENT, "get_b_user_has_event_zgid")
  }

  def getDeleteZGID(task: Task): Unit = {
    val appId = task.getAppId
    ImpalaDao.createBUserDeleteTable("b_user_delete_" + appId)
    ImpalaDao.truncateTable("b_user_delete_" + appId)
    ImpalaDao.getBUserDeleteZGID("b_user_delete_" + appId, "b_user_no_use_annoy_" + appId, "b_user_has_event_" + appId)
    FrontDao.insertFinishedTaskStep(task, TaskStep.B_USER_DELETE, "get_b_user_delete_zgid")
  }

  def generateKuduEventAllZGID(task: Task): Unit = {
    val appId = task.getAppId
    ImpalaDao.computeTableInfo("b_user_no_use_annoy_" + appId)
    ImpalaDao.computeTableInfo("b_user_has_event_" + appId)
    val oldName = FrontDao.getOldName("kudu_b_user_event_all_" + appId)
    ImpalaDao.getKuduEventAllZGID(oldName, "b_user_delete_" + appId)
    FrontDao.insertFinishedTaskStep(task, TaskStep.KUDU_EVENT_ALL, "insert_kudu_event_all")
  }

  def delKuduEventAllZGID(task: Task): Unit = {
    val appId = task.getAppId
    val oldName = FrontDao.getOldName("kudu_b_user_event_all_" + appId)
    ImpalaDao.deleteKuduEventAllZGID(oldName, "b_user_delete_" + appId)
    FrontDao.insertFinishedTaskStep(task, TaskStep.DEL_KUDU_EVENT_ALL, "delete_kudu_event_all")
  }

  def generateKuduEventAttrZGID(task: Task): Unit = {
    val appId = task.getAppId
    val oldName = FrontDao.getOldName("kudu_b_user_event_attr_" + appId)
    ImpalaDao.getKuduEventAttrZGID(oldName, "b_user_delete_" + appId)
    FrontDao.insertFinishedTaskStep(task, TaskStep.KUDU_EVENT_ATTR, "insert_kudu_event_attr")
  }

  def delKuduEventAttrZGID(task: Task): Unit = {
    val appId = task.getAppId
    val oldName = FrontDao.getOldName("kudu_b_user_event_attr_" + appId)
    ImpalaDao.deleteKuduEventAttrZGID(oldName, "b_user_delete_" + appId);
    FrontDao.insertFinishedTaskStep(task, TaskStep.DEL_KUDU_EVENT_ATTR, "del_kudu_event_attr")
  }

  def delBUserZGID(task: Task): Unit = {
    val appId = task.getAppId
    ImpalaDao.deleteBUserAnonymous("b_user_" + appId, "b_user_delete_" + appId)
    FrontDao.insertFinishedTaskStep(task, TaskStep.DEL_B_USER, "del_b_user")
    FrontDao.updateTaskStatus(Task.TASK_SUCCESS, task)
  }

  def insertHasEvent(task: Task): Unit = {
    val appId = task.getAppId
    val oldName = FrontDao.getOldName("kudu_b_user_event_all_" + appId)
    ImpalaDao.getHasEventZGID("b_user_has_event_" + appId, oldName)
  }


  {
    taskStepList.add(new TaskStepRunner {
      override def runTaskStep(task: Task) = {
        getBUserAnonymousZGID(task)
      }
    })
    taskStepList.add(new TaskStepRunner {
      override def runTaskStep(task: Task) = {
        getHasEventZGID(task)
      }
    })
    taskStepList.add(new TaskStepRunner {
      override def runTaskStep(task: Task) = {
        getDeleteZGID(task)
      }
    })
    taskStepList.add(new TaskStepRunner {
      override def runTaskStep(task: Task) = {
        if ("true".equals(LoadService.loadEventAll)) {
          generateKuduEventAllZGID(task)
        }
      }
    })
    taskStepList.add(new TaskStepRunner {
      override def runTaskStep(task: Task) = {
        if ("true".equals(LoadService.loadEventAll)) {
          delKuduEventAllZGID(task)
        }
      }
    })
    taskStepList.add(new TaskStepRunner {
      override def runTaskStep(task: Task) = {
        generateKuduEventAttrZGID(task)
      }
    })
    taskStepList.add(new TaskStepRunner {
      override def runTaskStep(task: Task) = {
        delKuduEventAttrZGID(task)
      }
    })
    taskStepList.add(new TaskStepRunner {
      override def runTaskStep(task: Task) = {
        delBUserZGID(task)
      }
    })
    //todo 添加初始化数据
    taskStepList.add(new TaskStepRunner {
      override def runTaskStep(task: Task) = {
        insertHasEvent(task)
      }
    })
  }
}