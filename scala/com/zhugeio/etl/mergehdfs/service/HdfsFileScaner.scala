package com.zhugeio.etl.mergehdfs.service

import java.io.IOException
import java.util

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, LocalFileSystem, Path}
import org.apache.log4j.Logger
import com.zhugeio.etl.load.LoadConfig
import org.apache.hadoop.hdfs.DistributedFileSystem

import scala.collection.convert.decorateAsScala._

/**
  * Created by hanqi on 17-2-28.
  */
object HdfsFileScaner {

  val filesystem = initHdfsFilesys()
  val logger = Logger.getLogger(HdfsFileScaner.getClass)
  val fileSizeThreshold = LoadConfig.getInt(LoadConfig.MERGEHDFS_FILE_SIZE_THRESHOLD)

  def initHdfsFilesys(): FileSystem = {
    try {
      if (LoadConfig.getProp(LoadConfig.FLAG_HA).trim.equals("true")) {
        val conf = new Configuration()
        conf.set("fs.defaultFS", LoadConfig.getProp(LoadConfig.DEFAULTFS))

        val nameServices = LoadConfig.getProp(LoadConfig.DFS_NAMESERVICES)
        conf.set("dfs.nameservices", nameServices)

        val key1 = "dfs.ha.namenodes." + nameServices
        val value1 = LoadConfig.getProp(LoadConfig.DFS_HA_NAMESPACE)
        conf.set(key1, value1);

        val key2 = "dfs.namenode.rpc-address." + nameServices + "." + value1.split(",")(0)
        val value2 = LoadConfig.getProp(LoadConfig.RPCZ1)
        conf.set(key2, value2)

        val key3 = "dfs.namenode.rpc-address." + nameServices + "." + value1.split(",")(1)
        val value3 = LoadConfig.getProp(LoadConfig.RPCZ2)
        conf.set(key3, value3)

        val key4 = "dfs.client.failover.proxy.provider." + nameServices
        conf.set(key4, "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");
        conf.set("fs.hdfs.impl", classOf[DistributedFileSystem].getName());
        conf.set("fs.file.impl", classOf[LocalFileSystem].getName())
        FileSystem.get(conf)

      } else {
        val conf = new Configuration()
        conf.set("fs.defaultFS", LoadConfig.getProp(LoadConfig.DEFAULTFS))
        conf.set("fs.hdfs.impl", classOf[DistributedFileSystem].getName());
        conf.set("fs.file.impl", classOf[LocalFileSystem].getName())
        FileSystem.get(conf)
      }
    } catch {
      case e: IOException => {
        logger.error("init hdfs FileSystem exception, exiting the etl-parquet-merge :")
        System.exit(1)
        null
      }
    }


  }

  //遍历hdfs文件
  def listFiles(prefix: String): Set[String] = {
    val beginMills = System.currentTimeMillis()
    val list = new util.ArrayList[String]()
    val path = new Path(prefix)
    if (!filesystem.exists(path)) {
      return list.asScala.toSet
    }
    val status = filesystem.listFiles(path, true)
    while (status.hasNext) {
      list.add(status.next().getPath.toString.replaceAll(LoadConfig.getProp(LoadConfig.DEFAULTFS), ""))
    }
    logger.info("listFiles:" + prefix + "," + (System.currentTimeMillis() - beginMills))
    list.asScala.toSet
  }


  //遍历hdfs目录
  def listDirs(prefix: String): Set[String] = {
    val beginMills = System.currentTimeMillis()
    val list = new util.ArrayList[String]()
    val path = new Path(prefix)
    if (!filesystem.exists(path)) {
      return list.asScala.toSet
    }
    val status = filesystem.listStatus(path)
    for (s <- status) {
      list.add(s.getPath.toString.replaceAll(LoadConfig.getProp(LoadConfig.DEFAULTFS), ""))
    }
    logger.info("listDirs:" + prefix + "," + (System.currentTimeMillis() - beginMills))
    list.asScala.toSet
  }

  //遍历hdfs文件,符合小文件标准
  def listlittleFiles(prefix: String): Set[String] = {
    val beginMills = System.currentTimeMillis()
    val list = new util.ArrayList[String]()
    val path = new Path(prefix)
    if (!filesystem.exists(path)) {
      return list.asScala.toSet
    }
    val status = filesystem.listFiles(path, true)
    while (status.hasNext) {
      val tmpFile = status.next();
      if (tmpFile.getLen < fileSizeThreshold * 1024 * 1024L) {
        list.add(tmpFile.getPath.toString.replaceAll(LoadConfig.getProp(LoadConfig.DEFAULTFS), ""))
      }
    }
    logger.info("listFiles:" + prefix + "," + (System.currentTimeMillis() - beginMills))
    logger.info("文件小于:" +fileSizeThreshold + "M,"+  list.toArray.mkString(","))
    list.asScala.toSet
  }
}
