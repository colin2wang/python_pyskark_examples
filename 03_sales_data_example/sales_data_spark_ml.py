"""
Spark SQL + MLlib 简单示例
--------------------------------
1. 用 SQL 计算每个客户的
   - 订单数
   - 购买商品种类数
   - 总金额
2. 将上述 3 维特征向量喂给 MLlib K-means
3. 输出客户分群结果
"""
import webbrowser

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("SQL_MLlib_Demo")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ------------------------------------------------------------------
# 1. 读取数据（沿用你已有的 CSV，也可以换成 Hive 表）
# ------------------------------------------------------------------
order_items = spark.read.option("header", "true").csv("sales_data_order_items.csv") \
                       .selectExpr("cast(order_id as string) order_id",
                                   "cast(product_id as string) product_id",
                                   "cast(quantity as int) quantity")
products = spark.read.option("header", "true").csv("sales_data_products.csv") \
                    .selectExpr("cast(product_id as string) product_id",
                                "cast(price as double) price",
                                "cast(category as string) category")
orders = spark.read.option("header", "true").csv("sales_data_orders.csv") \
                  .selectExpr("cast(order_id as string) order_id",
                              "cast(customer_id as string) customer_id")

# ------------------------------------------------------------------
# 2. SQL 层特征工程
# ------------------------------------------------------------------
order_items.createOrReplaceTempView("oi")
products.createOrReplaceTempView("p")
orders.createOrReplaceTempView("o")

feature_sql = """
SELECT
    o.customer_id,
    COUNT(DISTINCT o.order_id)          AS order_cnt,
    COUNT(DISTINCT p.category)          AS category_cnt,
    SUM(p.price * oi.quantity)          AS total_amt
FROM oi
JOIN p   ON oi.product_id = p.product_id
JOIN o   ON oi.order_id   = o.order_id
GROUP BY o.customer_id
"""
feat_df = spark.sql(feature_sql)

# ------------------------------------------------------------------
# 3. MLlib 管道：VectorAssembler -> K-means
# ------------------------------------------------------------------
assembler = VectorAssembler(inputCols=["order_cnt", "category_cnt", "total_amt"],
                            outputCol="features")
kmeans = KMeans(k=3, seed=1)          # 简单分 3 群
pipeline = Pipeline(stages=[assembler, kmeans])

model = pipeline.fit(feat_df)

# ------------------------------------------------------------------
# 4. 查看结果
# ------------------------------------------------------------------
clustered = model.transform(feat_df) \
                .select("customer_id", "order_cnt", "category_cnt", "total_amt", "prediction")
clustered.orderBy("customer_id").show(20, truncate=False)

# 可选：保存结果
# clustered.write.mode("overwrite").csv("customer_cluster_result")

# ------------------------------------------------------------------
# 5. 简单评估：簇内平方误差和
# ------------------------------------------------------------------
km_model = model.stages[1]   # 取出 KMeansModel
print("Within-Set Sum of Squared Errors =", km_model.summary.trainingCost)

# ------------------------------------------------------------------
# 6. 保持 Spark UI 可访问（沿用你脚本的习惯）
# ------------------------------------------------------------------
# Keep the Spark session running so you can check the Spark UI
# Adding an input prompt to prevent the Python process from terminating
print("\nSpark session is running. You can access the Spark UI at http://localhost:4040")
webbrowser.open("http://localhost:4040")

print("Press Enter to close the Spark session and exit...")
input()  # This will wait for user input before exiting
# spark.stop()