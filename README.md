# Assignment 2 — DataFrame Operations and Spark Architecture

## Real dataset used (no synthetic rows)
This implementation uses the **UCI Online Retail** dataset, a real transaction dataset from a UK-based online retailer, covering transactions from 01/12/2010 to 09/12/2011.

Official source: https://archive.ics.uci.edu/dataset/352/online+retail

Original source columns: InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country. The downloader retrieves the original Excel file and converts it to CSV without creating records.

### Important differences from the assignment's illustrative schema
The original UCI data does **not** contain a separate Category, Store Location, or Transaction ID field by those names:
- InvoiceNo is the source invoice identifier.
- Description is used as ProductName.
- Country is the available geographic field (not a store branch/location).
- There is no product category column, so category revenue cannot honestly be computed. The code provides product-wise revenue instead.
- UnitPrice is denominated in GBP. Therefore the requested ₹10,000 threshold cannot be applied directly. The code demonstrates the same filter at £10,000 and labels the currency clearly.
- A CSV row is a transaction line, not necessarily a whole invoice. `TotalSales` is line-level Quantity × UnitPrice. Invoice-level totals can be obtained by grouping on InvoiceNo if needed.

No missing categories, store locations, or INR amounts are invented.

## Requirements
- Java 8/11/17 (Java 17 recommended)
- Scala 2.12
- Apache Spark 3.5.1
- Maven
- Python 3 with pandas and openpyxl

Install conversion dependencies:
```bash
python3 -m pip install pandas openpyxl
```

## Download original data
From the project root:
```bash
python3 scripts/download_dataset.py
```

This creates:
- `data/raw/online-retail-original.xlsx`
- `data/raw/online-retail.csv`

## Build
```bash
mvn clean package
```

## Run locally
```bash
spark-submit --master 'local[*]' \
  --class SalesDataFrameAnalysis \
  target/sales-dataframe-spark-1.0.0.jar \
  data/raw/online-retail.csv
```

## Tasks implemented
1. Load CSV as a Spark DataFrame.
2. Display schema and sample records.
3. Identify null and invalid values.
4. Calculate line sales as Quantity × UnitPrice.
5. Product-wise revenue and units sold.
6. Top five products by units sold.
7. Country-wise revenue.
8. Filter line sales above £10,000 (source currency).
9. Group, aggregate, sort and filter.
10. Use `explain(true)` to inspect logical and physical execution plans.
11. Demonstrate lazy evaluation by defining a query then triggering it with `show()`.
12. Convert selected DataFrame columns to an RDD and compare execution models.

## Spark UI / DAG
While the job is running, open http://localhost:4040. Inspect Jobs, Stages, SQL/DataFrame, and DAG visualization. `explain(true)` prints parsed, analyzed, optimized logical plans and the physical plan.

## RDD vs DataFrame
- RDD: distributed collection of JVM objects; transformations are explicit; no schema-based relational optimization.
- DataFrame: distributed rows with a schema; Spark SQL's Catalyst optimizer rewrites logical plans and the execution engine optimizes physical execution.
- Both are lazy; actions trigger execution.
- DataFrames are usually preferable for structured analytical queries; RDDs are useful for lower-level custom processing.

## Reference
Chen, D. (2015). Online Retail [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5BW33
