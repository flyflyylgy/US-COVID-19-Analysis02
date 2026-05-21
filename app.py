# from flask import Flask, jsonify, render_template
# from pyspark.sql import SparkSession
# import threading
# import time
# import os
# from datetime import datetime
#
# app = Flask(__name__)
#
# # 初始化Spark
# spark = SparkSession.builder \
#     .appName("CovidDashboardAPI") \
#     .config("spark.sql.parquet.mergeSchema", "true") \
#     .getOrCreate()
#
# # 数据缓存
# latest_data = {
#     "national": {"total_cases": 0, "total_deaths": 0, "updated_at": "等待数据..."},
#     "states": [],
#     "updated_at": "等待数据..."
# }
#
#
# def validate_data(data):
#     """严格数据验证"""
#     if not data or not isinstance(data, dict):
#         return False
#     return True
#
#
# def get_latest_data():
#     """获取最新数据"""
#     try:
#         # 读取全国数据
#         national_df = spark.read.parquet("output/covid_stats/national")
#         national_row = national_df.first()
#
#         # 读取州数据
#         state_df = spark.read.parquet("output/covid_stats/state")
#         states = state_df.orderBy("rank").collect()
#
#         return {
#             "national": {
#                 "total_cases": national_row["total_cases"] if national_row else 0,
#                 "total_deaths": national_row["total_deaths"] if national_row else 0,
#                 "updated_at": national_row["last_updated"] if national_row else "无数据"
#             },
#             "states": [row.asDict() for row in states],
#             "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
#         }
#     except Exception as e:
#         print(f"数据获取错误: {str(e)}")
#         return None
#
#
# def update_cache():
#     """定期更新数据缓存"""
#     global latest_data
#     while True:
#         try:
#             new_data = get_latest_data()
#             if new_data and validate_data(new_data):
#                 latest_data = new_data
#                 print(f"数据更新于 {latest_data['updated_at']}")
#             else:
#                 print("获取的数据未通过验证，保留旧数据")
#         except Exception as e:
#             print(f"更新缓存时出错: {str(e)}")
#         time.sleep(5)
#
#
# @app.route('/')
# def index():
#     return render_template('index.html')
#
#
# @app.route('/api/data')
# def get_data():
#     """提供数据API接口"""
#     try:
#         if validate_data(latest_data):
#             return jsonify({
#                 "national": latest_data["national"],
#                 "states": latest_data["states"][:10],  # 只返回前10个州
#                 "updated_at": latest_data["updated_at"]
#             })
#         return jsonify({"error": "数据暂不可用"}), 503
#     except Exception as e:
#         print(f"API接口错误: {str(e)}")
#         return jsonify({"error": "服务器内部错误"}), 500
#
#
# if __name__ == '__main__':
#     # 启动数据更新线程
#     threading.Thread(target=update_cache, daemon=True).start()
#
#     # 启动Flask应用
#     app.run(host='0.0.0.0', port=5000, threaded=True)
#

from flask import Flask, jsonify, render_template
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *
import threading
import time
import os
from datetime import datetime, timedelta

app = Flask(__name__)

# 初始化Spark
spark = SparkSession.builder \
    .appName("CovidDashboardAPI") \
    .config("spark.sql.parquet.mergeSchema", "true") \
    .getOrCreate()

# 定义输出Schema
output_schema = StructType([
    StructField("state", StringType()),
    StructField("total_cases", LongType()),
    StructField("total_deaths", LongType()),
    StructField("last_updated", StringType()),
    StructField("rank", IntegerType())
])

# 数据缓存
latest_data = {
    "national": {"total_cases": 0, "total_deaths": 0, "updated_at": "等待数据..."},
    "top_cases": [],
    "top_deaths": [],
    "trend_data": [],
    "updated_at": "等待数据..."
}


def validate_data(data):
    """严格数据验证"""
    if not data or not isinstance(data, dict):
        return False

    # 检查必需字段
    required = {
        "national": ["total_cases", "total_deaths", "updated_at"],
        "top_cases": ["state", "total_cases", "rank"],
        "top_deaths": ["state", "total_deaths", "rank"]
    }

    for section, fields in required.items():
        if section not in data:
            return False
        if isinstance(data[section], list):
            for item in data[section]:
                if not all(field in item for field in fields):
                    return False
        else:
            if not all(field in data[section] for field in fields):
                return False

    # 检查排名从1开始且连续
    ranks = [item['rank'] for item in data['top_cases']]
    if sorted(ranks) != list(range(1, len(ranks) + 1)):
        print(f"排名不连续: {ranks}")
        return False

    # 检查数据有效性
    if any(item['total_cases'] <= 0 for item in data['top_cases']):
        print("存在无效的确诊数据")
        return False

    return True


def get_latest_data():
    """获取最新数据并进行修复"""
    try:
        # 确保目录存在
        os.makedirs("output/covid_stats/state", exist_ok=True)
        os.makedirs("output/covid_stats/national", exist_ok=True)

        # 读取州数据（指定Schema）
        state_df = spark.read.schema(output_schema).parquet("output/covid_stats/state") \
            .filter(F.col("total_cases") > 0) \
            .filter(F.col("total_deaths") > 0) \
            .filter(F.col("state").isNotNull()) \
            .filter(F.col("rank") > 0) \
            .cache()

        # 读取全国数据
        national_df = spark.read.parquet("output/covid_stats/national") \
            .filter(F.col("total_cases") > 0) \
            .cache()

        # 获取TOP10州
        top_cases = state_df.orderBy(F.asc("rank")).limit(10).collect()
        top_deaths = state_df.orderBy(F.desc("total_deaths")).limit(10).collect()

        # 计算全国总数
        state_sum = state_df.agg(
            F.sum("total_cases").alias("sum_cases"),
            F.sum("total_deaths").alias("sum_deaths")
        ).first()

        national_row = national_df.first()
        national_cases = max(
            national_row["total_cases"] if national_row else 0,
            state_sum["sum_cases"] or 0
        )
        national_deaths = max(
            national_row["total_deaths"] if national_row else 0,
            state_sum["sum_deaths"] or 0
        )

        # 获取趋势数据
        trend_data = state_df.filter(
            F.col("last_updated") >= (datetime.now() - timedelta(hours=2))
        ).orderBy(F.desc("last_updated")).limit(1000).collect()

        # 释放缓存
        state_df.unpersist()
        national_df.unpersist()

        return {
            "national": {
                "total_cases": national_cases,
                "total_deaths": national_deaths,
                "updated_at": national_row["last_updated"] if national_row else "无数据"
            },
            "top_cases": [row.asDict() for row in top_cases],
            "top_deaths": [row.asDict() for row in top_deaths],
            "trend_data": [row.asDict() for row in trend_data],
            "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
    except Exception as e:
        print(f"数据获取错误: {str(e)}")
        return None


def update_cache():
    """定期更新数据缓存"""
    global latest_data
    while True:
        try:
            new_data = get_latest_data()
            if new_data and validate_data(new_data):
                latest_data = new_data
                print(f"数据更新于 {latest_data['updated_at']}")
            else:
                print("获取的数据未通过验证，保留旧数据")
        except Exception as e:
            print(f"更新缓存时出错: {str(e)}")
        time.sleep(10)


@app.route('/')
def index():
    return render_template('index.html')


@app.route('/api/data')
def get_data():
    """提供数据API接口"""
    try:
        if validate_data(latest_data):
            return jsonify(latest_data)
        return jsonify({"error": "数据暂不可用"}), 503
    except Exception as e:
        print(f"API接口错误: {str(e)}")
        return jsonify({"error": "服务器内部错误"}), 500


if __name__ == '__main__':
    # 启动数据更新线程
    threading.Thread(target=update_cache, daemon=True).start()

    # 启动Flask应用
    app.run(host='0.0.0.0', port=5000, threaded=True)
    spark.stop()