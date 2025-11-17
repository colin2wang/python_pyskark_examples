#!/usr/bin/env python3
# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from datetime import datetime

def main():
    # 1. 创建 SparkSession（local[*] 表示用本地所有核）
    spark = SparkSession.builder \
        .appName("HelloWorld-Time") \
        .getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")          # 减少垃圾日志

    # 2. 构造一句 Hello-World + 当前时间
    msg = f"Hello, PySpark! Now is {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"

    # 3. 并行化一个单元素 RDD，然后收集回来打印
    rdd = sc.parallelize([msg], 1)  # 1 个分区
    collected = rdd.collect()

    # 4. 打印（在 Driver 端输出）
    for line in collected:
        print(line)

    # 5. 停止
    spark.stop()

if __name__ == "__main__":
    main()