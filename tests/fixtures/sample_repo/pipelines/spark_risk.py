from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("risk").getOrCreate()

trades = spark.read.format("delta").load("s3a://quant-lake/trades")
prices = spark.table("mart.daily_prices")
exposures = trades.join(prices, "isin").groupBy("book").sum("notional")
exposures.write.mode("overwrite").saveAsTable("risk.exposures")
exposures.createOrReplaceTempView("exposures_v")
spark.sql("""
    INSERT INTO risk.var_inputs
    SELECT book, `sum(notional)` AS notional FROM exposures_v
""")
