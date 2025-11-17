from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("PySpark WordCount SQL")
         .getOrCreate())

# 1. 读文本，一行一列，列名默认 value
lines = spark.read.text("data.txt")

# 2. 注册临时视图
lines.createOrReplaceTempView("lines")

# 3. 纯 SQL 写法
word_counts = spark.sql("""
    SELECT word, COUNT(*) AS cnt
    FROM lines
    LATERAL VIEW explode(split(value, ' ')) t AS word
    WHERE word != ''
    GROUP BY word
    ORDER BY cnt DESC
""")

# 4. 查看结果
word_counts.show(truncate=False)

# 如果想返回 Python 列表
results = word_counts.collect()
print(results)

spark.stop()