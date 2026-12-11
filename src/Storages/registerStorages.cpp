#include <Storages/StorageFactory.h>
#include <Storages/registerStorages.h>

#include "config.h"
#include <config_register.h>

namespace DB
{

void registerStorageLog(StorageFactory & factory);
void registerStorageStripeLog(StorageFactory & factory);
void registerStorageMergeTree(StorageFactory & factory);
void registerStorageNull(StorageFactory & factory);
void registerStorageMerge(StorageFactory & factory);
void registerStorageBuffer(StorageFactory & factory);
void registerStorageDistributed(StorageFactory & factory);
void registerStorageRemote(StorageFactory & factory);
void registerStorageMemory(StorageFactory & factory);
void registerStorageQueryRunner(StorageFactory & factory);
void registerStorageFile(StorageFactory & factory);
void registerStorageURL(StorageFactory & factory);
void registerStorageDictionary(StorageFactory & factory);
void registerStorageSet(StorageFactory & factory);
void registerStorageJoin(StorageFactory & factory);
void registerStorageView(StorageFactory & factory);
void registerStorageMaterializedView(StorageFactory & factory);
void registerStorageGenerateRandom(StorageFactory & factory);
void registerStorageExecutable(StorageFactory & factory);
void registerStorageWindowView(StorageFactory & factory);
void registerStorageLoop(StorageFactory & factory);
void registerStorageFuzzQuery(StorageFactory & factory);
void registerStorageTimeSeries(StorageFactory & factory);
void registerStorageAlias(StorageFactory & factory);

#if USE_ARROWFLIGHT && REGISTER_ARROWFLIGHT_TABLE_ENGINE
void registerStorageArrowFlight(StorageFactory & factory);
#endif

#if USE_RAPIDJSON || USE_SIMDJSON
void registerStorageFuzzJSON(StorageFactory & factory);
#endif

#if USE_AWS_S3
void registerStorageS3(StorageFactory & factory);
void registerStorageHudi(StorageFactory & factory);
void registerStorageS3Queue(StorageFactory & factory);
#endif

#if USE_PARQUET && USE_DELTA_KERNEL_RS
void registerStorageDeltaLake(StorageFactory & factory);
#endif

#if USE_AVRO
void registerStorageIceberg(StorageFactory & factory);
void registerStoragePaimon(StorageFactory & factory);
#endif

#if USE_AZURE_BLOB_STORAGE
void registerStorageAzureQueue(StorageFactory & factory);
#endif

#if USE_HDFS
#  if USE_HIVE
void registerStorageHive(StorageFactory & factory);
#  endif
#endif

void registerStorageODBC(StorageFactory & factory);
void registerStorageJDBC(StorageFactory & factory);

#if USE_MYSQL
void registerStorageMySQL(StorageFactory & factory);
#endif

#if USE_MONGODB && REGISTER_MONGODB_TABLE_ENGINE
void registerStorageMongoDB(StorageFactory & factory);
#endif
#if USE_YTSAURUS
void registerStorageYTsaurus(StorageFactory & factory);
#endif

void registerStorageRedis(StorageFactory & factory);
void registerStorageBigQuery(StorageFactory & factory);


#if USE_RDKAFKA
void registerStorageKafka(StorageFactory & factory);
#endif

#if USE_AMQPCPP
void registerStorageRabbitMQ(StorageFactory & factory);
#endif

#if USE_NATSIO
void registerStorageNATS(StorageFactory & factory);
#endif

#if USE_ROCKSDB
void registerStorageEmbeddedRocksDB(StorageFactory & factory);
#endif

#if USE_LIBPQXX
void registerStoragePostgreSQL(StorageFactory & factory);
void registerStorageMaterializedPostgreSQL(StorageFactory & factory);
#endif

#if USE_FILELOG
void registerStorageFileLog(StorageFactory & factory);
#endif

#if USE_SQLITE
void registerStorageSQLite(StorageFactory & factory);
#endif

void registerStorageKeeperMap(StorageFactory & factory);

void registerStorageObjectStorage(StorageFactory & factory);

void registerStorages()
{
    auto & factory = StorageFactory::instance();

#if REGISTER_LOG_TABLE_ENGINE
    registerStorageLog(factory);
    registerStorageStripeLog(factory);
#endif
    registerStorageMergeTree(factory);
    registerStorageNull(factory);
    registerStorageMerge(factory);
    registerStorageBuffer(factory);
    registerStorageDistributed(factory);
    registerStorageRemote(factory);
    registerStorageMemory(factory);
    registerStorageQueryRunner(factory);
#if REGISTER_FILE_TABLE_ENGINE
    registerStorageFile(factory);
#endif
#if REGISTER_URL_TABLE_ENGINE
    registerStorageURL(factory);
#endif
    registerStorageDictionary(factory);
    registerStorageSet(factory);
    registerStorageJoin(factory);
    registerStorageView(factory);
    registerStorageMaterializedView(factory);
    registerStorageGenerateRandom(factory);
#if REGISTER_EXECUTABLE_TABLE_ENGINE
    registerStorageExecutable(factory);
#endif
    registerStorageWindowView(factory);
    registerStorageLoop(factory);
    registerStorageFuzzQuery(factory);
#if REGISTER_TIMESERIES_TABLE_ENGINE
    registerStorageTimeSeries(factory);
#endif
    registerStorageAlias(factory);

#if USE_ARROWFLIGHT && REGISTER_ARROWFLIGHT_TABLE_ENGINE
    registerStorageArrowFlight(factory);
#endif

#if USE_RAPIDJSON || USE_SIMDJSON
    registerStorageFuzzJSON(factory);
#endif

#if USE_AZURE_BLOB_STORAGE && REGISTER_AZURE_BLOB_QUEUE_TABLE_ENGINE
    registerStorageAzureQueue(factory);
#endif

#if USE_AVRO && REGISTER_ICEBERG_TABLE_ENGINE
    registerStorageIceberg(factory);
#endif
#if USE_AVRO
    registerStoragePaimon(factory);
#endif

#if USE_AWS_S3
    registerStorageHudi(factory);
#endif
#if USE_AWS_S3 && REGISTER_S3_QUEUE_TABLE_ENGINE
    registerStorageS3Queue(factory);
#endif

#if USE_PARQUET && USE_DELTA_KERNEL_RS
    registerStorageDeltaLake(factory);
#endif

#if USE_HDFS
#  if USE_HIVE
    registerStorageHive(factory);
#  endif
#endif

#if REGISTER_ODBC_TABLE_ENGINE
    registerStorageODBC(factory);
    registerStorageJDBC(factory);
#endif

#if USE_MYSQL && REGISTER_MYSQL_TABLE_ENGINE
    registerStorageMySQL(factory);
#endif

#if USE_MONGODB && REGISTER_MONGODB_TABLE_ENGINE
    registerStorageMongoDB(factory);
#endif

#if USE_YTSAURUS && REGISTER_YTSAURUS_TABLE_ENGINE
    registerStorageYTsaurus(factory);
#endif
#if REGISTER_REDIS_TABLE_ENGINE
    registerStorageRedis(factory);
#endif
    registerStorageBigQuery(factory);

#if USE_RDKAFKA
    registerStorageKafka(factory);
#endif

#if USE_FILELOG && REGISTER_FILELOG_TABLE_ENGINE
    registerStorageFileLog(factory);
#endif

#if USE_AMQPCPP
    registerStorageRabbitMQ(factory);
#endif

#if USE_NATSIO && REGISTER_NATS_TABLE_ENGINE
    registerStorageNATS(factory);
#endif

#if USE_ROCKSDB
    registerStorageEmbeddedRocksDB(factory);
#endif

#if USE_LIBPQXX
    registerStoragePostgreSQL(factory);
    registerStorageMaterializedPostgreSQL(factory);
#endif

#if USE_SQLITE
    registerStorageSQLite(factory);
#endif

#if REGISTER_KEEPER_MAP_TABLE_ENGINE
    registerStorageKeeperMap(factory);
#endif

#if REGISTER_OBJECT_STORAGE_TABLE_ENGINE
    registerStorageObjectStorage(factory);
#endif
}

}
