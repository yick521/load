package com.zhugeio.etl.mergehdfs

import com.zhugeio.etl.load.LoadConfig
import com.zhugeio.etl.load.service.LoadService.getBatchId
import com.zhugeio.etl.mergehdfs.service.{HdfsFileScaner, MergeHdfsServiceSingle}
import org.apache.commons.lang3.StringUtils
import org.apache.log4j.Logger

/**
  * Created by yanghongyue on 23-2-28.
  */
object MergeHdfsApp {
    val logger = Logger.getLogger(this.getClass)
    def main(args: Array[String]): Unit = {
        val batchId = getBatchId()
        var loadBatch = com.zhugeio.etl.load.dao.FrontDao.getTodayBatch(batchId)
        while (loadBatch==null || loadBatch.getStatus == 0){
            logger.info("batchId:"+batchId +"今日load还未完成，需等待load完成后进行小文件合并")
            Thread.sleep(30000L)
            loadBatch = com.zhugeio.etl.load.dao.FrontDao.getTodayBatch(batchId)
        }
        if (loadBatch.getStatus == 1) {
            logger.info("batchId:"+batchId +"今日load已完成，开始进行小文件合并")
            val dayNum = Integer.parseInt(LoadConfig.getProp(LoadConfig.MERGE_DAY))
            val startTime = MergeHdfsServiceSingle.getStartMill(-dayNum)
            val some = com.zhugeio.etl.mergehdfs.dao.FrontDao.getMergAppIds(startTime)
            val todayBatch =MergeHdfsServiceSingle.getSingleMergeBatchId()+":"+dayNum+":"+HdfsFileScaner.fileSizeThreshold+":"+LoadConfig.getProp(LoadConfig.MERGEHDFS_NUMBER_PIECE)
            logger.info("todayBatch:"+todayBatch)
            if (!some.isEmpty) {
                val appIds =some.get;
                logger.info("appIds:"+appIds)
                if (StringUtils.isNotEmpty(appIds)) {
                    MergeHdfsServiceSingle.process(todayBatch,appIds)
                }
            }
        }
    }
}
