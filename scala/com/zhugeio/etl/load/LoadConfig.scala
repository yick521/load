package com.zhugeio.etl.load

import java.io.{BufferedReader, FileInputStream, InputStreamReader}
import java.util.Properties

/**
  * Created by hanqi on 18-8-1.
  */
object LoadConfig {
  val LOAD_EVENT_ALL = "load.event.all"
  val MERGE_DAY = "single.merge.day"

  val FRONT_DB_FILE = "front_db.properties";

  val IMPALA_DB_FILE = "impala_db.properties";

  val BEGIN_TIME = "begin.time"

  val APPIDS_SQL = "appIds.sql"

  val TRY_TIMES = "try.times"

  val SLEEP_SECONDS = "sleep.seconds"

  val KUDUHDFS_EXEPOOLSIZE = "kuduhdfs.exe.poolsize"

  val KUDUHDFS_INITPOOLSIZE = "kuduhdfs.init.poolsize"

  val KUDUHDFS_PARTITION_BATCH_NUM = "kuduhdfs.partition.batch.num"

  val ANONY_POOLSIZE = "anony.poolsize"

  val ANONY_OPEN = "anony.open"

  val ANONY_SINGLE_APPIDS = "anony.single.appids"

  val ANONY_BLACK_APPIDS = "anony.black.appids"

  val MERGEHDFS_NUMBER_PIECE = "mergehdfs.number.piece";

  val MERGEHDFS_POOLSIZE = "mergehdfs.poolsize";

  val MERGEHDFS_DEADLINE = "mergehdfs.deadline"

  val MERGEHDFS_EXEMINUTE = "mergehdfs.execute.minute"

  val MERGEHDFS_FILE_SIZE_THRESHOLD = "mergehdfs.filesize.threshold"

  val FLAG_HA = "flag.ha"

  val DEFAULTFS = "fs.defaultFS"

  val LOCATION = "impala.location"

  val DFS_NAMESERVICES = "dfs.nameservices"

  val DFS_HA_NAMESPACE = "dfs.ha.namenodes.namespace"

  val RPCZ1 = "dfs.namenode.rpc-address.namespace.z1"

  val RPCZ2 = "dfs.namenode.rpc-address.namespace.z2"

  val KUDU_MASTER = "kudu.master"

  val IMPALA_DB = "impala.db"

  val REBUILD_INTERVAL = "rebuild.table.interval"

  val DROP_KUDU_TABLE = "drop.kudu.table"

  val IS_DELETE_DATA = "is.delete.data"

  val BACKUP_TABLE_NAME = "backup.table.name"

  val CLEAN_DAYS = "clean.days"

  val KUDUBACKUP_POOLSIZE = "kudubackup.poolsize";

  val KUDUBACKUP_OPEN = "kudubackup.open"

  val SINGLE_APPIDS = "single.appids"

  val SM4_PRIKEY_PATH = "sm4_priKey_path"

  val ENCRYPTION_TYPE = "encryption_type"


  val properties = new Properties()

  properties.load(this.getClass.getClassLoader.getResourceAsStream("config.properties"))

  def getProp(key: String): String = {
    properties.getProperty(key);
  }

  def getProp(key: String, defaultValue: String): String = {
    properties.getProperty(key, defaultValue)
  }

  def getInt(key: String): Int = {
    properties.getProperty(key).toInt
  }

  def getBoolean(key: String): Boolean = {
    properties.getProperty(key).toBoolean
  }

  def readFile(filename: String): String = {
    val ir = new BufferedReader(new InputStreamReader(new FileInputStream(filename)))
    ir.readLine()
  }
}