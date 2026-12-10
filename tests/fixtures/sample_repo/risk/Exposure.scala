object Exposure {
  def main(args: Array[String]): Unit = {
    val positions = spark.read.parquet("s3a://quant-lake/positions/")
    val fx = spark.read.jdbc("jdbc:postgresql://pg.research.internal:5432/research", "ref.fx_rates", props)
    val usd = positions.join(fx, "ccy")
    usd.write.mode("append").parquet("s3a://quant-lake/risk/exposure_usd/")
  }
}
