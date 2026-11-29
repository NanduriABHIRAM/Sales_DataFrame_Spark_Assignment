import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object SalesDataFrameAnalysis {
  def main(args: Array[String]): Unit = {
    val input = if (args.nonEmpty) args(0) else "data/raw/online-retail.csv"
    val spark = SparkSession.builder()
      .appName("Sales Data Processing and Business Intelligence")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    try {
      // UCI Online Retail is real transaction data. Source currency is GBP.
      val raw = spark.read.option("header", "true").option("inferSchema", "true")
        .option("timestampFormat", "M/d/yyyy H:mm")
        .csv(input)

      println("\\n========== ORIGINAL DATASET SCHEMA ==========")
      raw.printSchema()
      println(s"Raw rows: ${raw.count()}")
      raw.show(10, truncate = false)

      println("\\n========== MISSING / INVALID VALUES ==========")
      raw.select(raw.columns.map(c =>
        sum(when(col(c).isNull || trim(col(c).cast("string")) === "", 1).otherwise(0)).alias(c)
      ): _*).show(false)
      val invalid = raw.filter(
        col("InvoiceNo").isNull || col("StockCode").isNull ||
        col("Quantity").isNull || col("UnitPrice").isNull ||
        col("InvoiceDate").isNull || col("Country").isNull ||
        col("Quantity") <= 0 || col("UnitPrice") < 0
      )
      println(s"Rows with missing essential fields or invalid quantity/price: ${invalid.count()}")

      // Preserve source columns; exclude invalid monetary/quantity rows and cancellations.
      val clean = raw.filter(
        col("InvoiceNo").isNotNull && col("StockCode").isNotNull &&
        col("Description").isNotNull && col("Quantity").isNotNull &&
        col("UnitPrice").isNotNull && col("InvoiceDate").isNotNull &&
        col("Country").isNotNull && col("Quantity") > 0 && col("UnitPrice") >= 0 &&
        !col("InvoiceNo").cast("string").startsWith("C")
      ).withColumn("TotalSales", round(col("Quantity") * col("UnitPrice"), 2))
       .withColumn("ProductName", trim(col("Description")))
       .persist(StorageLevel.MEMORY_AND_DISK)

      println(s"Valid non-cancellation transaction lines: ${clean.count()}")
      println("\\n========== TOTAL SALES PER TRANSACTION LINE ==========")
      clean.select("InvoiceNo", "ProductName", "Country", "Quantity", "UnitPrice", "InvoiceDate", "TotalSales")
        .show(20, truncate = false)

      println("\\n========== PRODUCT REVENUE ==========")
      val productRevenue = clean.groupBy("ProductName")
        .agg(round(sum("TotalSales"), 2).alias("RevenueGBP"),
             sum("Quantity").alias("UnitsSold"))
      productRevenue.orderBy(desc("RevenueGBP")).show(20, truncate = false)

      println("\\n========== TOP FIVE BEST-SELLING PRODUCTS BY UNITS ==========")
      productRevenue.orderBy(desc("UnitsSold")).show(5, truncate = false)

      println("\\n========== LOCATION-WISE REVENUE (COUNTRY) ==========")
      clean.groupBy("Country").agg(round(sum("TotalSales"), 2).alias("RevenueGBP"))
        .orderBy(desc("RevenueGBP")).show(50, truncate = false)

      println("\\n========== TRANSACTION LINES ABOVE 10,000 SOURCE-CURRENCY UNITS ==========")
      println("Note: source currency is GBP, so threshold is £10,000, not ₹10,000.")
      clean.filter(col("TotalSales") > 10000)
        .select("InvoiceNo", "ProductName", "Quantity", "UnitPrice", "TotalSales", "Country")
        .show(50, truncate = false)

      println("\\n========== AGGREGATION / SORT / FILTER ==========")
      clean.groupBy("Country").agg(round(sum("TotalSales"), 2).alias("RevenueGBP"))
        .filter(col("RevenueGBP") > 10000)
        .orderBy(desc("RevenueGBP")).show(50, truncate = false)

      println("\\n========== DATAFRAME EXECUTION PLAN / DAG ==========")
      val query = clean.filter(col("Quantity") >= 5)
        .groupBy("Country").agg(sum("TotalSales").alias("RevenueGBP"))
        .orderBy(desc("RevenueGBP"))
      query.explain(true)
      query.show(20, truncate = false)

      println("\\n========== LAZY EVALUATION ==========")
      val lazyQuery = clean.filter(col("UnitPrice") > 10)
        .groupBy("ProductName").agg(sum("TotalSales").alias("RevenueGBP"))
      println("A DataFrame transformation has been defined; no output requested yet.")
      println("The following show() is an action and triggers execution:")
      lazyQuery.show(10, truncate = false)

      println("\\n========== RDD VS DATAFRAME COMPARISON ==========")
      val rdd = clean.select("Country", "TotalSales").rdd
        .map(row => (row.getString(0), row.getAs[Double](1)))
        .reduceByKey(_ + _)
      println("RDD result (country revenue, sample):")
      rdd.take(10).foreach(println)
      println("DataFrame uses schema-aware relational optimization (Catalyst) and Tungsten execution.")
      println("RDD gives lower-level object transformations; the developer controls operations explicitly.")
      println("Spark UI: http://localhost:4040 while the application is running.")
    } finally {
      spark.stop()
    }
  }
}
