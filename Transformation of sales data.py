# Databricks notebook source
# MAGIC %md
# MAGIC #### Transformations 

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

df_orders=spark.read.csv('/Volumes/manivaka/default/raw_data/orders.csv',header=True,inferSchema=True)
df_orders.show()

# COMMAND ----------

df_cust=spark.read.csv('/Volumes/manivaka/default/raw_data/customers.csv',header=True,inferSchema=True)
df_cust.show()

# COMMAND ----------

df_custorder=df_cust.join(df_orders,df_cust.customer_id==df_orders.customer_id,'inner').drop(df_orders.customer_id)
df_custorder.show()


# COMMAND ----------

df_custorder=df_cust.join(df_orders,df_cust.customer_id==df_orders.customer_id,'left_outer').drop(df_orders.customer_id)
df_custorder=df_custorder.withColumn('order_date',to_date(df_custorder.order_date,'MM-dd-yyyy'))\
                         .withColumn('order_year',year(df_custorder.order_date))\
                         .withColumn('order_month',month(df_custorder.order_date))\
                         .withColumn('order_day',day(df_custorder.order_date))
df_custorder.show()

# COMMAND ----------

df_custorder.groupBy('customer_id').agg(count("order_id")).alias('count')

df_custorder.withColumn('order_id',when(df_custorder.order_id.isNull(),lit(0)).otherwise(df_custorder.order_id)).show()
df_custorder.show()

# COMMAND ----------



# COMMAND ----------


df_summary=df_custorder.groupBy("customer_id")\
                 .agg(
                     (count("order_id")).alias('count'),
                      count("order_id").alias("order_count"),
                      sum("order_amount").alias("total_spend"),
                      avg("order_amount").alias("avg_order_value")
                 )
display(df_summary)




# COMMAND ----------

display(df_summary)

# COMMAND ----------

df_summary.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("manivaka.default.orders_summary")
