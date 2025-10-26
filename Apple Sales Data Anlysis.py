# Databricks notebook source
from pyspark.sql.functions import *

# COMMAND ----------

df_ord=spark.read.table('manivaka.default.sales')
display(df_ord)
df_prod=spark.read.table('deltatable.default.products')
display(df_prod)

# COMMAND ----------

df_prodsales=df_ord.join(df_prod,df_ord.product_id==df_prod.Product_ID,'inner')
df_prodsales = df_prodsales.drop(df_prod.Product_ID)
display(df_prodsales)


# COMMAND ----------


display(df_prodsales)

# COMMAND ----------

df_prodsale=df_prodsales.groupBy('store_id').agg(sum('quantity').alias('Total Quantity Sold'))
display(df_prodsale)

# COMMAND ----------

df_prodsale=df_prodsales.groupBy('Product_Name').agg(sum('quantity').alias('Total Quantity Sold'))
display(df_prodsale)

# COMMAND ----------



# COMMAND ----------

df_prodsale=df_prodsale.join(df_prod,df_prodsale.Product_Name==df_prod.Product_Name,'inner')
display(df_prodsale)

# COMMAND ----------

df_prodsale=df_prodsale.withColumn('totalpriceofeachitem',col('Price')*col('Total Quantity Sold'))
display(df_prodsale)