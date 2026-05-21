# import threading
# import time
# from pyspark.sql import SparkSession
# from pyspark.sql import functions as F
# from pyspark.sql.types import *
# from pyspark.sql.window import Window
# import os
# import shutil
#
#
# def clean_dirs():
#     """清理输出目录"""
#     paths = ["output/covid_stats", "checkpoints"]
#     for path in paths:
#         try:
#             shutil.rmtree(path, ignore_errors=True)
#             os.makedirs(path, exist_ok=True)
#         except Exception as e:
#             print(f"清理目录 {path} 失败: {str(e)}")
#             raise
#
#
# clean_dirs()
#
# # 初始化Spark
# spark = SparkSession.builder \
#     .appName("CovidDataProcessor") \
#     .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.rocksdb:rocksdbjni:6.20.3") \
#     .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
#     .config("spark.sql.shuffle.partitions", "8") \
#     .config("spark.executor.memory", "4g") \
#     .config("spark.driver.memory", "4g") \
#     .config("spark.default.parallelism", "16") \
#     .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
#     .config("spark.sql.streaming.stateStore.providerClass", "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider") \
#     .config("spark.sql.streaming.stateStore.rocksdb.compactOnCommit", "true") \
#     .config("spark.sql.streaming.metricsEnabled", "true") \
#     .config("spark.ui.enabled", "true") \
#     .config("spark.ui.port", "4041") \
#     .getOrCreate()
#
# # 定义Schema
# input_schema = StructType([
#     StructField("date", StringType(), nullable=False),
#     StructField("county", StringType(), nullable=False),
#     StructField("state", StringType(), nullable=False),
#     StructField("cases", IntegerType(), nullable=False),
#     StructField("deaths", IntegerType(), nullable=False),
#     StructField("timestamp", StringType(), nullable=False),
#     StructField("line_id", IntegerType(), nullable=False)
# ])
#
# # 从Kafka读取数据
# kafka_df = spark.readStream \
#     .format("kafka") \
#     .option("kafka.bootstrap.servers", "192.168.88.130:9092") \
#     .option("subscribe", "covid_data") \
#     .option("startingOffsets", "earliest") \
#     .option("failOnDataLoss", "false") \
#     .option("maxOffsetsPerTrigger", "10000") \
#     .load()
#
# # 数据处理
# parsed_df = kafka_df.select(
#     F.from_json(F.col("value").cast("string"), input_schema).alias("data")
# ).select("data.*").withColumn(
#     "processing_time", F.current_timestamp()
# ).withColumn(
#     "event_time", F.to_timestamp(F.col("timestamp"))
# ).filter(
#     (F.col("cases") > 0) &
#     (F.col("state").isNotNull())
# ).dropDuplicates(["state", "date", "line_id"])
#
# # 各州聚合统计
# state_stats = parsed_df \
#     .withWatermark("event_time", "10 minutes") \
#     .groupBy("state") \
#     .agg(
#     F.sum("cases").alias("total_cases"),
#     F.sum("deaths").alias("total_deaths"),
#     F.max("event_time").alias("last_updated")
# )
#
# # 全国聚合统计
# national_stats = parsed_df \
#     .withWatermark("event_time", "10 minutes") \
#     .agg(
#     F.sum("cases").alias("total_cases"),
#     F.sum("deaths").alias("total_deaths"),
#     F.max("event_time").alias("last_updated")
# )
#
# # 状态变量
# processing_status = {
#     "state_batches": 0,
#     "national_batches": 0,
#     "total_records": 0,
#     "last_update": time.time(),
#     "is_complete": False
# }
#
#
# def process_state_batch(batch_df, batch_id):
#     if batch_df.count() > 0:
#         # 添加排名
#         ranked_df = batch_df.withColumn(
#             "rank", F.row_number().over(Window.orderBy(F.desc("total_cases")))
#         )
#
#         # 更新状态
#         processing_status["state_batches"] += 1
#         processing_status["total_records"] += batch_df.count()
#         processing_status["last_update"] = time.time()
#
#         # 写入数据
#         ranked_df.write \
#             .mode("overwrite") \
#             .parquet("output/covid_stats/state")
#
#
# def process_national_batch(batch_df, batch_id):
#     if batch_df.count() > 0:
#         processing_status["national_batches"] += 1
#         processing_status["last_update"] = time.time()
#
#         batch_df.write \
#             .mode("overwrite") \
#             .parquet("output/covid_stats/national")
#
#
# # 启动查询
# state_query = state_stats.writeStream \
#     .outputMode("complete") \
#     .foreachBatch(process_state_batch) \
#     .option("checkpointLocation", "checkpoints/state_stats") \
#     .trigger(processingTime="5 seconds") \
#     .start()
#
# national_query = national_stats.writeStream \
#     .outputMode("complete") \
#     .foreachBatch(process_national_batch) \
#     .option("checkpointLocation", "checkpoints/national_stats") \
#     .trigger(processingTime="5 seconds") \
#     .start()
#
#
# # 监控线程
# def log_progress():
#     while True:
#         state_status = state_query.lastProgress
#         national_status = national_query.lastProgress
#
#         if state_status and national_status:
#             print(f"\n处理进度 [{time.strftime('%H:%M:%S')}]")
#             print(f"州批次: {processing_status['state_batches']} | "
#                   f"全国批次: {processing_status['national_batches']}")
#             print(f"处理记录: {processing_status['total_records']} | "
#                   f"输入速率: {state_status['inputRowsPerSecond']:.1f} 行/秒")
#             print(f"状态: {'运行中' if not processing_status['is_complete'] else '已完成'}")
#
#             # 检查是否完成
#             if state_status['numInputRows'] == 0 and national_status['numInputRows'] == 0:
#                 if time.time() - processing_status['last_update'] > 30:  # 30秒无新数据视为完成
#                     processing_status['is_complete'] = True
#                     print("\n数据处理完成！等待退出...")
#                     time.sleep(10)
#                     state_query.stop()
#                     national_query.stop()
#                     spark.stop()
#                     break
#
#         time.sleep(5)
#
#
# # 启动监控线程
# threading.Thread(target=log_progress, daemon=True).start()
#
# # 主程序
# try:
#     spark.streams.awaitAnyTermination()
# except KeyboardInterrupt:
#     print("\n手动终止...")
#     state_query.stop()
#     national_query.stop()
#     spark.stop()



import threading
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
import os
import shutil


def clean_dirs():
    """清理输出目录"""
    paths = ["output/covid_stats", "checkpoints"]
    for path in paths:
        try:
            shutil.rmtree(path, ignore_errors=True)
            os.makedirs(path, exist_ok=True)
        except Exception as e:
            print(f"清理目录 {path} 失败: {str(e)}")
            raise


clean_dirs()

# 初始化Spark
spark = SparkSession.builder \
    .appName("CovidDataProcessor") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.executor.memory", "4g") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
    .config("spark.driver.host", "localhost") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .config("spark.ui.enabled", "false") \
    .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.kryoserializer.buffer.max", "512m") \
    .config("spark.driver.extraJavaOptions", "-Dio.netty.tryReflectionSetAccessible=true") \
    .getOrCreate()
# 设置应用名称（显示在Spark UI和日志中）
# 添加Kafka集成依赖（使用Spark 3.5.0对应的Kafka connector）
# 强制删除流式处理的临时检查点（开发环境常用）
# 设置shuffle操作的分区数（根据数据量调整）
# 执行器内存配置（生产环境需根据集群调整）
# 驱动器内存配置（处理大数据集时需要增加）
# 动态分区覆盖模式（避免全表覆盖）
# 禁用Spark UI（批处理作业可关闭以节省资源）
# 禁用状态操作的正确性检查（提升流处理性能）
# 使用Kryo序列化（比Java序列化更高效）
# 增大Kryo序列化缓冲区（处理大对象时需要）
# 定义输入数据Schema
input_schema = StructType([
    StructField("date", StringType(), nullable=False),
    StructField("county", StringType(), nullable=False),
    StructField("state", StringType(), nullable=False),
    StructField("cases", IntegerType(), nullable=False),
    StructField("deaths", IntegerType(), nullable=False),
    StructField("timestamp", StringType(), nullable=False),
    StructField("line_id", IntegerType(), nullable=False)
])

# 输出数据Schema
output_schema = StructType([
    StructField("state", StringType()),
    StructField("total_cases", LongType()),
    StructField("total_deaths", LongType()),
    StructField("last_updated", StringType()),
    StructField("rank", IntegerType())
])

# 从Kafka读取数据
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "192.168.88.130:9092") \
    .option("subscribe", "covid_data") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

# 数据处理
parsed_df = kafka_df.select(
    F.from_json(F.col("value").cast("string"), input_schema).alias("data")
).select("data.*").withColumn(
    "processing_time", F.current_timestamp()
).withColumn(
    "event_time", F.to_timestamp(F.col("timestamp"))
).filter(
    (F.col("cases") > 0) &  # 过滤掉无效数据
    (F.col("state").isNotNull())
).dropDuplicates(["state", "date", "line_id"])
# 数据处理流程注释：

# 1. 从Kafka DataFrame中选择value列（原始JSON数据）
#    - 将二进制value列转为字符串类型
#    - 使用预定义的input_schema解析JSON结构
#    - 解析结果命名为"data"临时字段

# 2. 展开嵌套的JSON数据结构
#    - 将data对象的所有子字段提升为顶级列

# 3. 添加处理时间戳列
#    - 记录Spark处理当前数据的时间点
#    - 列名：processing_time

# 4. 转换事件时间列
#    - 将原始timestamp字符串转为标准Timestamp类型
#    - 列名：event_time

# 5. 数据质量过滤
#    - 只保留cases大于0的有效记录
#    - 确保state字段不为空值

# 6. 数据去重处理
#    - 基于复合键（state+date+line_id）去除重复记录
#    - 防止因数据重传等原因导致的重复
# 各州聚合统计
state_stats = parsed_df \
    .withWatermark("event_time", "1 hour") \
    .groupBy(
    "state",
    F.window(F.col("event_time"), "30 minutes", "30 minutes")
).agg(
    F.sum("cases").alias("total_cases"),
    F.sum("deaths").alias("total_deaths"),
    F.max("event_time").alias("last_updated")
).select(
    "state",
    "total_cases",
    "total_deaths",
    F.date_format("last_updated", "yyyy-MM-dd HH:mm:ss").alias("last_updated")
)

# 全国聚合统计
national_stats = parsed_df \
    .withWatermark("event_time", "1 hour") \
    .groupBy(F.window(F.col("event_time"), "30 minutes")) \
    .agg(
    F.sum("cases").alias("total_cases"),
    F.sum("deaths").alias("total_deaths"),
    F.max("event_time").alias("last_updated")
)


# 处理州数据批次
def process_state_batch(batch_df, batch_id):
    if batch_df.count() > 0:
        # 添加排名并过滤无效数据
        ranked_df = batch_df.filter(
            (F.col("total_cases") > 0) &
            (F.col("total_deaths") >= 0)
        ).withColumn(
            "rank",
            F.row_number().over(Window.orderBy(F.desc("total_cases")))
        )

        # 确保目录存在
        os.makedirs("output/covid_stats/state", exist_ok=True)

        # 写入前验证Schema
        if set(ranked_df.columns) == set(field.name for field in output_schema):
            ranked_df.write \
                .mode("overwrite") \
                .parquet("output/covid_stats/state")
        else:
            print(f"Schema不匹配: 预期{output_schema}, 实际{ranked_df.schema}")


# 处理全国数据批次
def process_national_batch(batch_df, batch_id):
    if batch_df.count() > 0:
        # 确保目录存在
        os.makedirs("output/covid_stats/national", exist_ok=True)

        batch_df.orderBy(F.desc("last_updated")) \
            .limit(1) \
            .write \
            .mode("overwrite") \
            .parquet("output/covid_stats/national")


# 启动查询
state_query = state_stats.writeStream \
    .outputMode("update") \
    .foreachBatch(process_state_batch) \
    .option("checkpointLocation", "checkpoints/state_stats") \
    .start()

national_query = national_stats.writeStream \
    .outputMode("update") \
    .foreachBatch(process_national_batch) \
    .option("checkpointLocation", "checkpoints/national_stats") \
    .start()


# 监控线程
def log_progress():
    while True:
        state_status = state_query.lastProgress
        national_status = national_query.lastProgress
        if state_status and national_status:
            print(f"\n处理进度: "
                  f"州批次 {state_status['batchId']} | "
                  f"全国批次 {national_status['batchId']} | "
                  f"输入行: {state_status['numInputRows']}")
        time.sleep(5)


threading.Thread(target=log_progress, daemon=True).start()

# 主程序
try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("手动终止...")
    state_query.stop()
    national_query.stop()
    spark.stop()