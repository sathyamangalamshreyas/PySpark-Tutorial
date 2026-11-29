import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium")

with app.setup:
    import marimo as mo

    from pyspark.sql import SparkSession
    from pyspark.sql.functions import spark_partition_id
    from pyspark.sql import types as T
    from pyspark.sql import functions as F, Window

    import subprocess
    import re
    import json
    import sys
    import time

    from pathlib import Path


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### PySpark Tutorial
    """)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    #### Configuration
    """)
    return


@app.function
def get_spark(app="course"):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("rdd-notebooks")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    #### Dataframes in Spark

    - Dataframes in Spark are split into partitions and they are immutable
    - Every transformation returns a new dataframe
    """)
    return


@app.cell
def _():
    spark = get_spark("dataframes")
    return (spark,)


@app.cell
def _(spark):
    # Create spark dataframe without explict schema definition

    rows = [
        (1, "Lahore", "Electronics", 120.5),
        (2, "Austin", "Books", 18.0),
        (3, "Berlin", "Home", 64.25),
        (4, "Lahore", "Books", 22.0),
    ]

    df = spark.createDataFrame(rows, ["order_id", "city", "category", "amount"])
    return df, rows


@app.cell
def _(df):
    df.show()
    return


@app.cell
def _(df):
    df.printSchema()
    return


@app.cell
def _(df):
    print(f"Rows: {df.count()}, Columns: {df.columns}")
    return


@app.cell
def _(rows, spark):
    # Create spark dataframe with scheme definition

    schema = "order_id INT, city STRING, category STRING, amount DOUBLE"

    df2 = spark.createDataFrame(rows, schema)
    return (df2,)


@app.cell
def _(df2):
    mo.ui.table(df2)
    return


@app.cell
def _(df2):
    df2.printSchema()
    return


@app.cell
def _(df2):
    (df2.withColumn("partition_id", spark_partition_id())
         .groupBy("partition_id").count()
         .orderBy("partition_id")
         .show()
    )
    return


@app.cell
def _(df2):
    df2.where(df2.amount > 50).show()
    return


@app.cell
def _(df2):
    print("partitions:", df2.rdd.getNumPartitions())
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Read data files
    """)
    return


@app.cell
def _(spark):
    orders = spark.read.csv("data/raw/orders/", header=True, inferSchema=True)
    return (orders,)


@app.cell
def _(orders):
    orders.printSchema()
    return


@app.cell
def _(orders):
    print(f"Order rows: {orders.count():,}")
    return


@app.cell
def _(orders):
    mo.ui.dataframe(orders, limit=10, page_size=10)
    return


@app.cell
def _(spark):
    products = spark.read.json("data/raw/products.jsonl")
    return (products,)


@app.cell
def _(products):
    products.printSchema()
    return


@app.cell
def _(products):
    products.show(3, truncate=False)
    return


@app.cell
def _(spark):
    customers = spark.read.option("header", True).csv("data/raw/customers.csv")
    return (customers,)


@app.cell
def _(customers):
    print(f"Customers rows: {customers.count()}")
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Convert to Parquet format
    """)
    return


@app.cell
def _(orders):
    orders.write.mode("overwrite").parquet("data/demo/orders_parquet")
    return


@app.cell
def _(spark):
    back = spark.read.parquet("data/demo/orders_parquet/")
    return (back,)


@app.cell
def _(back):
    print(f"Parquet Rows: {back.count():,}")
    return


@app.cell
def _(back):
    back.printSchema()
    return


@app.cell
def _():
    # Execute the command and capture stdout/stderr as strings
    result = subprocess.run(
        ["du", "-sh", "data/raw/orders", "data/demo/orders_parquet"],
        capture_output=True,
        text=True
    )

    # Access the captured output string
    du_output = result.stdout

    # Display cleanly in marimo (or print(du_output) for console output)
    mo.plain_text(du_output) if result.returncode == 0 else mo.plain_text(result.stderr)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Define Schemas and Read files
    """)
    return


@app.cell
def _():
    ORDERS = T.StructType([
        T.StructField("order_id", T.LongType()),
        T.StructField("order_ts", T.TimestampType()),
        T.StructField("customer_id", T.IntegerType()),
        T.StructField("product_id", T.StringType()),
        T.StructField("quantity", T.IntegerType()),
        T.StructField("status", T.StringType()),
        T.StructField("updated_at", T.TimestampType()),
    ])
    return (ORDERS,)


@app.cell
def _():
    CUSTOMERS = "customer_id INT, name STRING, city STRING, signup_date DATE"
    return (CUSTOMERS,)


@app.cell
def _():
    PRODUCTS = T.StructType([
        T.StructField("product_id", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("category", T.StringType()),
        T.StructField("price", T.DoubleType()),
    ])
    return (PRODUCTS,)


@app.cell
def _(ORDERS, spark):
    orders_schema = spark.read.csv("data/raw/orders/", header=True, schema=ORDERS)
    return (orders_schema,)


@app.cell
def _(CUSTOMERS, spark):
    customers_schema = spark.read.csv("data/raw/customers.csv", header=True, schema=CUSTOMERS)
    return (customers_schema,)


@app.cell
def _(PRODUCTS, spark):
    products_schema = spark.read.schema(PRODUCTS).json("data/raw/products.jsonl")
    return (products_schema,)


@app.cell
def _(orders_schema):
    orders_schema.printSchema()
    return


@app.cell
def _(customers_schema):
    customers_schema.printSchema()
    return


@app.cell
def _(customers_schema, orders_schema, products_schema):
    print(f"orders with schema: \t\t{orders_schema.count():,}, \ncustomers with schema: \t\t{customers_schema.count():,}, \nproducts with schema: \t\t{products_schema.count():,}")
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Bad orders
    """)
    return


@app.cell
def _(ORDERS, spark):
    df_bad_orders = spark.read.csv("data/bad_orders.csv", header=True, schema=ORDERS)
    return (df_bad_orders,)


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    #### Because of **Permissive mode**, the bad records are shown as NULL
    """)
    return


@app.cell
def _(df_bad_orders):
    df_bad_orders.show()
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    #### New schema to show corrupt records explicitly
    """)
    return


@app.cell
def _(ORDERS):
    with_bad = T.StructType(ORDERS.fields +[T.StructField("_corrupt", T.StringType())])
    return (with_bad,)


@app.cell
def _(spark, with_bad):
    df_bad_orders_expl = spark.read.csv("data/bad_orders.csv", header=True, schema=with_bad, columnNameOfCorruptRecord="_corrupt")
    return (df_bad_orders_expl,)


@app.cell
def _(df_bad_orders_expl):
    df_bad_orders_expl.show()
    return


@app.cell
def _(df_bad_orders_expl):
    df_bad_orders_expl.cache()
    return


@app.cell
def _(ORDERS, df_bad_orders_expl, spark):
    df_bad_orders_expl.where(df_bad_orders_expl._corrupt.isNotNull()).select("order_id", "_corrupt").show(truncate=False)
    try:
        spark.read.csv("data/bad_orders.csv", header=True, schema=ORDERS, mode="FAILFAST").collect()
    except Exception as e:
        match = re.search(r"(\[MALFORMED[^\]]*\])", str(e))
        if match:
            print(f"FAILFAST stopped the job: {match.group(1)}")
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Data Transformations
    """)
    return


@app.cell
def _(orders_schema):
    orders_schema.printSchema()
    return


@app.cell
def _(orders_schema):
    orders_schema.select("order_id", "product_id", "quantity", "status").show(5)
    return


@app.cell
def _(orders_schema):
    paid = orders_schema.filter((F.col("status") == "paid") & (F.col("quantity") > 0))
    return (paid,)


@app.cell
def _(paid):
    print(f"paid orders: {paid.count():,}")
    return


@app.cell
def _(orders_schema):
    print(f"Bad Quantity: {orders_schema.filter(F.col('quantity') <= 0).count():,}")
    return


@app.cell
def _(orders_schema):
    enriched = (orders_schema
        .withColumn("order_date", F.to_date("order_ts"))
        .withColumn("hour", F.hour("order_ts"))
        .withColumn("size", F.when(F.col("quantity") >= 3, "large").otherwise("normal"))
        .withColumn("quantity", F.col("quantity").cast("long"))
        .withColumnRenamed("status", "order_status"))

    enriched.select("order_id", "order_date", "hour", "quantity", "size", "order_status").show(5)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    #### String Transformations
    """)
    return


@app.cell
def _(products_schema):
    products_schema.show(3)
    return


@app.cell
def _(products_schema):
    string_transform  = (products_schema
        .withColumn("code", F.concat_ws("-", F.upper(F.substring("category", 1, 3)), "product_id"))
        .withColumn("band", F.expr("CASE WHEN price <= 50 THEN 'low' WHEN price < 200 THEN 'mid' ELSE 'high' END")))

    string_transform.select("code", "name", "price", "band").show(10)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ##### Add a col called "weekend" which is true when the order_date falls on a saturday or sunday.
    - Use the method f.dayofweek which returns 1 for sunday and 7 for saturday
    """)
    return


@app.cell
def _(orders_schema):
    orders_schema.show(3)
    return


@app.cell
def _(orders_schema):
    df_with_weekend = (orders_schema
        .withColumn("date", F.to_date("order_ts"))
        .withColumn("day_of_week", F.dayofweek("order_ts"))
        .withColumn(
            "weekend",
            F.when(
                (F.dayofweek("order_ts") == 1) | (F.dayofweek("order_ts") == 7), True
            ).otherwise(False)
        ))
    df_with_weekend.select("order_ts", "date", "day_of_week", "weekend").filter(F.col("weekend")).show(10)
    return


@app.cell
def _(orders_schema):
    ## Alternate method

    df_with_weekend_alt = (orders_schema
        .withColumn("date", F.to_date("order_ts"))
        .withColumn("day_of_week", F.dayofweek("order_ts"))
        .withColumn(
            "weekend",
            F.dayofweek("order_ts").isin(1,7)
        ).filter("weekend"))
    df_with_weekend_alt.select("order_ts", "date", "day_of_week", "weekend").show(10)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Aggregation
    """)
    return


@app.cell
def _(orders_schema):
    order_agg = (orders_schema
        .filter("quantity > 0")
        .groupBy("status").count().orderBy(F.desc("count"))
                ).show()
    return


@app.cell
def _(orders_schema):
    daily = (orders_schema
        .filter("quantity > 0")
        .groupBy(F.to_date("order_ts").alias("day"))
        .agg(F.count("*").alias("orders"),
             F.sum("quantity").alias("units"),
             F.countDistinct("customer_id").alias("customers"),
             F.round(F.avg("quantity"), 2).alias("avg_qty"))
        .orderBy("day"))

    daily.show(10)
    return


@app.cell
def _(orders_schema):
    count_by_status = (orders_schema
        .filter("quantity > 0")
        .groupBy(F.to_date("order_ts").alias("day"))
        .pivot("status", ["paid", "shipped", "refunded"])
        .count()
        .orderBy("day"))

    count_by_status.show(5)
    return


@app.cell
def _(orders_schema):
    top = (orders_schema
        .filter("quantity > 0")
        .groupBy("product_id")
        .agg(F.sum("quantity").alias("units"))
        .orderBy(F.desc("units"))
        .limit(5)
          )

    top.show()
    return


@app.cell
def _(orders_schema):
    print(f"distinct customers: {(orders_schema.filter('quantity > 0').select('customer_id').distinct().count()):,}")

    print(f"\napprox distinct customers: {(orders_schema.filter('quantity > 0').agg(F.approx_count_distinct('customer_id')).first()[0]):,}")
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Joins
    """)
    return


@app.cell
def _(orders_schema):
    # print schema

    orders_schema.printSchema()
    return


@app.cell
def _(orders_schema):
    # Print baseline
    print(f"order total records: {orders_schema.count():,}")
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    #### Default join type in PySpark is inner join
    """)
    return


@app.cell
def _(orders_schema, products_schema):
    # Inner join

    inner = orders_schema.join(other=products_schema,
                               on="product_id",
                               how="inner")
    return (inner,)


@app.cell
def _(orders_schema, products_schema):
    # Left join

    left = orders_schema.join(other=products_schema,
                              on="product_id",
                              how="left")
    return (left,)


@app.cell
def _(orders_schema, products_schema):
    # anti join

    anti = orders_schema.join(other=products_schema,
                             on="product_id",
                             how="left_anti")
    return (anti,)


@app.cell
def _(anti, inner, left):
    print(f"Inner join count: \t{inner.count():,}, \nLeft join count: \t{left.count():,}, \nAnti join count: \t{anti.count():,}")
    return


@app.cell
def _(anti):
    # Shows the number od records in the orders table for which there is no corresponding product in the product table

    anti.groupBy("product_id").count().show()
    return


@app.cell
def _(customers_schema, orders_schema):
    # inner join (default)
    with_cust = orders_schema.join(other=customers_schema, on="customer_id")
    return (with_cust,)


@app.cell
def _(orders_schema, with_cust):
    orders_with_cust_id = orders_schema.where(
        "customer_id IS NOT NULL"
    ).count()

    joined_count = with_cust.count()
    return joined_count, orders_with_cust_id


@app.cell
def _(joined_count, orders_with_cust_id):
    print(
        f"Orders with a Customer ID: \t{orders_with_cust_id:,}",
        f"\nJoined Count: \t\t\t\t{joined_count:,}"
    )
    return


@app.cell
def _(customers_schema):
    duplicate_cust_id = customers_schema.groupBy("customer_id").count().where("count > 1")

    print(f"Duplicate Customer IDs: {duplicate_cust_id.count()}")
    return


@app.cell
def _(customers_schema, orders_schema):
    fixed = orders_schema.join(other=customers_schema.drop_duplicates(["customer_id"]), on="customer_id", how="inner")

    print(f"After removing duplicate customers: {fixed.count():,}")
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Broadcast Join

    - A broadcast join in Apache Spark is a join operation between two datasets where one of the datasets, often referred to as the “small” dataset, is small enough to fit entirely in the memory of each worker node in the cluster
    - When performing a broadcast join, Spark broadcasts the entire small dataset to all worker nodes before executing the join operation
    - This approach can significantly improve the performance of certain types of joins, especially when dealing with a small dataset joining with a much larger one
    """)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    | Physical Join Strategy | Best Dataset Sizes | Join Condition | Network Shuffle? | Sorting Required? | SQL / DataFrame Hint |
    | :--- | :--- | :--- | :--- | :--- | :--- |
    | **Broadcast Hash (BHJ)** | 1 Large + 1 Very Small (< 10MB) | Equi-join (`=`) | **No** (Broadcasts small table) | No | `BROADCAST` |
    | **Shuffle Hash (SHJ)** | 1 Large + 1 Medium | Equi-join (`=`) | **Yes** (Both tables) | No | `SHUFFLE_HASH` |
    | **Sort-Merge (SMJ)** | 2 Very Large Datasets | Equi-join (`=`) | **Yes** (Both tables) | **Yes** | `MERGE` |
    | **Broadcast Nested Loop** | 1 Large + 1 Very Small | Non-equi (`<`, `>`, `!=`) / Cross | **No** (Broadcasts small table) | No | `BROADCAST` *(used automatically for non-equi)* |
    | **Cartesian Product** | 2 Large Datasets | Non-equi (`<`, `>`, `!=`) / Cross | **Yes** (Full replication) | No | `SHUFFLE_REPLICATE_NL` |
    """)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    - In modern Spark (3.0+), Adaptive Query Execution is enabled by default
    - Even if Spark initially plans a Sort-Merge Join for two large datasets, AQE monitors the actual data sizes at runtime
    - If filters shrink one dataset down below the broadcast threshold mid-query, Spark will dynamically switch the Sort-Merge Join into a Broadcast Hash Join on the fly—and automatically split skewed partitions to prevent bottlenecks
    """)
    return


@app.cell
def _(orders_schema, products_schema, spark):
    # 1. Save the original threshold
    original_threshold = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")

    # 2. Disable and inspect
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

    orders_schema.join(other=products_schema, on="product_id", how="inner").explain()

    orders_schema.join(other=F.broadcast(products_schema), on="product_id", how="inner").explain()

    # 3. Restore the exact original value
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", original_threshold)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Window Functions
    """)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    - The core intuition behind PySpark Window functions is simple: **calculate an aggregate or ranking across a group of related rows without collapsing those rows into a single summary row**
    - Think of it as giving every row a "sliding window" to look at its neighbors while keeping its own identity
    """)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    **The Core Mental Model: groupBy vs. Window**

    To see why Window functions exist, compare them to a standard groupBy:
    - **groupBy() (Collapses Rows)**: Takes 1,000 employee rows across 5 departments and squashes them down into 5 rows—one average salary per department. You lose the individual employee details unless you join the summary back to the original table.
    - **Window (Preserves Rows)**: Keeps all 1,000 employee rows, looks across each employee's department, and attaches the department's average salary as a new column right next to each individual employee
    """)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    **The Three Building Blocks of a Window:**

    Whenever you define a Window specification in PySpark, you are answering three questions for each row:

    1. **partitionBy("col")** — Who are my neighbors?
       - This divides your dataset into independent buckets (just like groupBy)
       - Example: partitionBy("department") ensures that Sales employees are only compared to other Sales employees
       - Note: Under the hood, this triggers a network shuffle so all rows with the same partition key land on the same executor.
    2. **orderBy("col")** — In what sequence do I look at them?
       - Required when order matters—such as ranking (rank, row_number), looking backward/forward (lag, lead), or running totals
       - Example: orderBy(F.desc("salary")) sorts each department from highest paid to lowest paid.
    3. **Window Frame (rowsBetween / rangeBetween)** — How far forward or backward can I see?
        - By default, if you use orderBy, Spark looks from the start of the partition up to the current row (a running total)
        - You can narrow or widen this "lens" for moving averages—for example, rowsBetween(-2, 0) looks only at the 2 previous rows and the current row
    """)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    - Because partitionBy shuffles data across the network and orderBy sorts it within each partition, avoid calling Window.partitionBy() with no arguments on a large dataset
    - Without a partitionBy key, Spark is forced to pull every single row in your entire cluster onto one single executor to sort them, which is a common cause of OutOfMemoryError crashes
    """)
    return


@app.cell
def _(orders_schema):
    orders_clean = orders_schema.where(
        "quantity > 0 AND customer_id IS NOT NULL"
    ).drop_duplicates()
    return (orders_clean,)


@app.cell
def _():
    by_customer = Window.partitionBy("customer_id").orderBy("order_ts")
    return (by_customer,)


@app.cell
def _(by_customer, orders_clean):
    numbered = (orders_clean
        .withColumn("nth", F.row_number().over(by_customer))
        .withColumn("prev_ts", F.lag("order_ts").over(by_customer))
        .withColumn("gap_h", F.round((F.col("order_ts").cast("long") - F.col("prev_ts").cast("long")) / 3600, 1))
               )
    numbered.where("customer_id = 7").select("customer_id", "order_ts", "prev_ts", "nth", "gap_h").show(4)
    return (numbered,)


@app.cell
def _(numbered):
    # Customers with only one order

    first_ord = numbered.where("nth = 1")

    print(f"Customers with only one order: {first_ord.count():,}")
    return


@app.cell
def _(orders_clean, products_schema):
    sales = orders_clean.join(
        other=products_schema,
        on="product_id",
        how="inner"
    ).withColumn("revenue", F.col("quantity") * F.col("price"))
    return (sales,)


@app.cell
def _(sales):
    daily_sales = sales.groupBy(
        F.to_date("order_ts").alias("day")
    ).agg(F.round(F.sum("revenue"), 2).alias("revenue"))
    return (daily_sales,)


@app.cell
def _(daily_sales):
    # Cumulative total

    running = Window.orderBy("day").rowsBetween(Window.unboundedPreceding, Window.currentRow)

    daily_sales.withColumn("to_date", F.round(F.sum("revenue").over(running).cast("decimal(20,2)"), 2)).orderBy("day").show(5)
    return


@app.cell
def _(sales):
    by_cat = Window.partitionBy("category").orderBy(F.desc("revenue"))

    per_product = sales.groupBy("category", "product_id").agg(F.sum("revenue").cast("decimal(20,2)").alias("revenue"))
    return by_cat, per_product


@app.cell
def _(by_cat, per_product):
    per_product.withColumn(
        "rank", F.dense_rank().over(by_cat)
    ).where("rank <= 3").orderBy("category", "rank").show()
    return


@app.cell
def _(customers_schema):
    # for each city find the cutomer with the most orders
    customers_schema.show(5)
    return


@app.cell
def _(orders_clean):
    orders_clean.show(5)
    return


@app.cell
def _(customers_schema, orders_clean):
    cust_and_ord = orders_clean.join(
        other=customers_schema,
        on="customer_id",
        how="inner"
    ).where(F.col("status") != "refunded")
    return (cust_and_ord,)


@app.cell
def _(cust_and_ord):
    cust_and_ord.show(5)
    return


@app.cell
def _(cust_and_ord):
    agg_table_1 = cust_and_ord.groupBy(
        F.col("city"),
        F.col("customer_id")
    ).agg(F.count("order_id").alias("total_orders_by_customer"))
    return (agg_table_1,)


@app.cell
def _(agg_table_1):
    agg_table_1.show(5)
    return


@app.cell
def _():
    by_city = Window.partitionBy("city").orderBy(
        F.desc("total_orders_by_customer")
    )
    return (by_city,)


@app.cell
def _(agg_table_1, by_city):
    agg_table_1.withColumn(
        "rank", F.dense_rank().over(by_city)
    ).where("rank = 1").orderBy("city").show()
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Spark SQL
    """)
    return


@app.cell
def _(customers_schema, orders_schema, products_schema):
    # Create a temprorary (for this session only) view from a dataframe

    orders_schema.createOrReplaceTempView("orders_view")
    products_schema.createOrReplaceTempView("products_view")
    customers_schema.createOrReplaceTempView("customers_view")
    return


@app.cell
def _(spark):
    spark.sql('SHOW TABLES').show()
    return


@app.cell
def _(spark):
    city_revenue = spark.sql("""
    WITH clean_customers AS (
        SELECT DISTINCT
            customer_id,
            city
        FROM customers_view
    ),
    sales AS (
        SELECT
            o.customer_id,
            CAST(o.quantity * p.price AS DECIMAL(20, 2)) AS revenue
        FROM orders_view AS o
        INNER JOIN products_view AS p
            ON o.product_id = p.product_id
        WHERE o.quantity > 0
          AND o.status <> 'refunded'
    )
    SELECT
        c.city,
        COUNT(*) AS orders,
        ROUND(SUM(s.revenue), 0) AS revenue
    FROM sales AS s
    INNER JOIN clean_customers AS c
        ON s.customer_id = c.customer_id
    GROUP BY
        c.city
    ORDER BY
        revenue DESC
    """)
    return (city_revenue,)


@app.cell
def _(city_revenue):
    city_revenue.show()
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ##### Use both the Sataframe API and Spark SQL together
    """)
    return


@app.cell
def _(city_revenue):
    total = city_revenue.agg(F.sum("revenue")).first()[0]

    city_revenue.withColumn("share_pct", F.round(F.col("revenue") / total * 100)).show()
    return


@app.cell
def _(spark):
    spark.sql("SELECT status, COUNT(*) AS n FROM orders_view GROUP BY status").where("n > 5000").show()
    return


@app.cell
def _(city_revenue, spark):
    city_revenue.createOrReplaceTempView("city_revenue_view")

    spark.sql("SELECT city FROM city_revenue_view WHERE revenue > (SELECT AVG(revenue) FROM city_revenue_view)").show()
    return


@app.cell
def _(spark):
    spark.sql("SELECT * FROM city_revenue_view").explain()
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### User Defined Functions

    Not recommended unless absolutely needed
    """)
    return


@app.cell
def _(spark):
    df_udf = spark.range(3_000_000).withColumn(
        "price", (F.col("id") % 1000) + 0.99
    )
    return (df_udf,)


@app.function
def band(price):
    if price < 50:
        return "low"
    return "mid" if price < 200 else "high"


@app.cell
def _():
    band_udf = F.udf(band, T.StringType())
    return (band_udf,)


@app.cell
def _():
    builtin = F.when(F.col("price") < 50, "low").when(F.col("price") < 200, "mid").otherwise("high")
    return (builtin,)


@app.cell
def _(band_udf, builtin, df_udf):
    for name, expr in [("python udf", band_udf("price")), ("built-in", builtin)]:
        ti = time.perf_counter()
        counts = df_udf.withColumn("band", expr).groupBy("band").count().collect()
        print(f"{name}: {time.perf_counter() -ti:.2f}s", sorted((r.band, r["count"]) for r in counts))
    return


@app.cell
def _(band_udf, df_udf):
    df_udf.withColumn("band", band_udf("price")).explain()
    return


@app.function
@F.udf(returnType=T.StringType())
def initials(name):
    return "".join(w[0] for w in name.split()) if name else None


@app.cell
def _(spark):
    people = spark.createDataFrame(
        [
            ("Ada Lovelace", ),
            ("Allen Turing", ),
            (None, )
        ],
        "name STRING"
    )
    return (people,)


@app.cell
def _(people):
    people.show()
    return


@app.cell
def _(people):
    people.withColumn("initials", initials("name")).show()
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Nulls and Duplicates
    """)
    return


@app.cell
def _(orders_schema):
    orders_schema.select(
        [
            F.sum(F.col(c).isNull().cast("int")).alias(c) for c in orders_schema.columns
        ]
    ).show()
    return


@app.cell
def _(orders_schema):
    print(
        f"Total rows: \t\t\t{orders_schema.count():,}"
        f"\nDistinct rows: \t\t\t{orders_schema.distinct().count():,}"
        f"\nDistinct order IDs: \t{orders_schema.select('order_id').distinct().count():,}"
    )
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Data Cleaning
    """)
    return


@app.function
def latest(df, key, order_col):
    w = Window.partitionBy(key).orderBy(
        F.col(order_col).desc()
    )

    return (
        df.withColumn("_rn", F.row_number().over(w))
          .where(F.col("_rn") == 1)
          .drop("_rn")
    )


@app.function
def clean_customers(customers):
    return (
        customers
        .dropDuplicates(["customer_id"])
        .withColumn("city", F.coalesce(F.col("city"), F.lit("Unknown")))
    )


@app.function
def clean_orders(orders_schema, products_schema):
    # Step 1: Keep the latest record for each order
    o = latest(
        orders_schema.dropDuplicates(),
        "order_id",
        "updated_at"
    )

    # Step 2: Replace missing customer IDs with 0
    o = o.fillna({"customer_id": 0})

    # Step 3: Create a lookup of known product IDs
    known = products_schema.select(
        "product_id",
        F.lit(True).alias("_known")
    )

    # Step 4: Join orders with known products
    o = o.join(
        F.broadcast(known),
        "product_id",
        "left"
    )

    # Step 5: Identify invalid orders
    reason = (
        F.when(
            F.col("quantity").isNull() | (F.col("quantity") <= 0),
            "bad_quantity"
        )
        .when(
            F.col("_known").isNull(),
            "unknown_product"
        )
    )

    # Step 6: Add rejection reason and remove helper column
    o = o.withColumn("reject_reason", reason).drop("_known")

    # Step 7: Separate valid and rejected orders
    good = (
        o.where(F.col("reject_reason").isNull())
         .drop("reject_reason")
    )

    rejected = o.where(F.col("reject_reason").isNotNull())

    # Step 8: Return both DataFrames
    return good, rejected


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Apply the cleaning function
    """)
    return


@app.cell
def _(customers_schema, orders_schema, products_schema):
    good_ord, rejected_ord = clean_orders(orders_schema, products_schema)

    print(f"good: {good_ord.count():,}, Unique: {good_ord.select('order_id').distinct().count():,}")

    rejected_ord.groupBy("reject_reason").count().show()

    good_ord.groupBy("status").count().orderBy("status").show()

    print(f"customers: {clean_customers(customers_schema).count():,}")
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Write clean data to data-lake
    """)
    return


@app.cell
def _(orders_schema, products_schema):
    good, rejected = clean_orders(orders_schema, products_schema)

    good = good.withColumn("order_date", F.to_date("order_ts"))

    (good.write
        .mode("overwrite")
        .partitionBy("order_date")
        .parquet("data/lake/orders"))

    rejected.write.mode("overwrite").parquet("data/lake/rejected_orders")

    print(f"written: {good.count():,}, rejected: {rejected.count():,}")
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    #### Read from data-lake
    """)
    return


@app.cell
def _(spark):
    lake = spark.read.parquet("data/lake/orders/")

    lake.printSchema()
    return (lake,)


@app.cell
def _(lake):
    one_day = lake.where("order_date = '2026-10-03' AND quantity >= 3")

    print(f"One day large orders: {one_day.count():,}")

    print()

    one_day.explain()
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    #### lazy evaluation
    """)
    return


@app.cell
def _(orders_schema, products_schema):
    # Start measuring query planning time
    tim = time.perf_counter()

    sales_perf = (
        orders_schema
        .where(F.col("quantity") > 0)
        .join(
            F.broadcast(products_schema),
            "product_id"
        )
        .withColumn(
            "revenue",
            F.col("quantity") * F.col("price")
        )
        .groupBy("category")
        .agg(
            F.round(F.sum("revenue")).alias("revenue")
        )
    )

    print(
        f"Building the plan: {time.perf_counter() - tim:.3f}s"
    )

    # Start measuring execution time
    tim = time.perf_counter()

    rows_perf = sales_perf.collect()

    print(
        f"Running it: {time.perf_counter() - tim:.3f}s, "
        f"{len(rows_perf)} categories"
    )
    return (sales_perf,)


@app.cell
def _(sales_perf):
    print(sales_perf.explain("extended"))
    return


@app.cell
def _(orders_clean):
    for label in ["no cache, 1st", "no cache, 2nd"]:
        pt = time.perf_counter()
        num = orders_clean.count()
        print(f"\n{label}: {time.perf_counter() - pt:.2f}s, {num:,}")

    orders_clean.cache()

    for label in ["cached, 1st", "cached, 2nd"]:
        ptc = time.perf_counter()
        numc = orders_clean.count()
        print(f"\n{label}: {time.perf_counter() - ptc:.2f}s {numc:,}")

    orders_clean.unpersist()
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Narrow and Wide Operations in Spark
    """)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    # Narrow Operations vs Wide Operations in PySpark

    In PySpark, transformations are classified into two types based on how data is distributed across partitions:

    * **Narrow Transformations**
    * **Wide Transformations**

    Understanding the difference helps us understand how Spark processes data and optimize Spark jobs.

    ---

    ## 1. Narrow Transformations

    A **Narrow Transformation** is an operation where each output partition depends on data from only **one** input partition.

    * Data does not need to move between partitions.
    * No shuffle is required.
    * Generally faster and more efficient.
    * Multiple narrow transformations can be combined into a single stage through pipelining.

    ### Examples
    * `filter()`
    * `map()`
    * `flatMap()`
    * `select()`
    * `withColumn()`

    ### Example

    ```python
    # Create a DataFrame
    df = spark.createDataFrame(
        [(1, "John"), (2, "Alice"), (3, "Bob")],
        ["id", "name"],
    )

    # Narrow transformation
    filtered_df = df.filter(df.id > 1)

    filtered_df.show()
    ```

    ### Explanation
    The `filter()` operation processes each partition independently. It does not need data from other partitions.

    Therefore, no data shuffling is required.

    ---

    ## 2. Wide Transformations

    A **Wide Transformation** is an operation where an output partition depends on data from **multiple** input partitions.

    * Data may need to move across different partitions.
    * Requires a shuffle operation.
    * Generally slower than narrow transformations.
    * Usually creates a new stage in the Spark execution plan.
    * Involves network and disk I/O during shuffling.

    ### Examples
    * `groupBy()`
    * `groupByKey()`
    * `reduceByKey()`
    * `distinct()`
    * `join()` (in typical shuffle-based execution)
    * `orderBy()`
    * `repartition()`

    ### Example

    ```python
    # Create a DataFrame
    df = spark.createDataFrame(
        [
            ("IT", 50000),
            ("HR", 40000),
            ("IT", 60000),
            ("HR", 45000),
        ],
        ["department", "salary"],
    )

    # Wide transformation
    result_df = df.groupBy("department").sum("salary")

    result_df.show()
    ```

    ### Explanation
    The `groupBy()` operation groups records based on the department.

    Records belonging to the same department may exist in different partitions. Spark needs to bring these records together through a shuffle operation before calculating the sum.

    Therefore, `groupBy()` is a wide transformation.

    ---

    ## 3. Difference Between Narrow and Wide Transformations

    | Feature | Narrow Transformation | Wide Transformation |
    | :--- | :--- | :--- |
    | **Data dependency** | One input partition | Multiple input partitions |
    | **Data shuffling** | Not required | Usually required |
    | **Performance** | Generally faster | Generally slower |
    | **Network communication** | Minimal | Often required |
    | **Stage creation** | Can be pipelined within a stage | Usually creates a stage boundary |
    | **Examples** | `filter()`, `map()`, `select()` | `groupBy()`, `distinct()`, `repartition()` |

    ---

    ## 4. Visual Understanding

    ### Narrow Transformation
    Each input partition contributes to only one corresponding output partition.

    ```text
    Input Partitions       Output Partitions

    Partition 1  ------->  Partition 1

    Partition 2  ------->  Partition 2

    Partition 3  ------->  Partition 3
    ```

    ### Wide Transformation
    Data from multiple input partitions may be redistributed to create output partitions.

    ```text
    Input Partitions       Shuffle        Output Partitions

    Partition 1  ----\
                      \
    Partition 2  ------->  SHUFFLE  -----> Partition 1

    Partition 3  ------/             -----> Partition 2
    ```

    ---

    ## 5. Key Takeaway

    * **Narrow Transformation:** Data processing happens independently within partitions, without requiring a shuffle.
    * **Wide Transformation:** Data may need to move across partitions, requiring a shuffle.

    > **Remember:**
    - Narrow transformations are generally more efficient because they avoid shuffling data across the cluster.
    - Wide transformations are generally more expensive because shuffling involves network communication, serialization, and potentially disk I/O.
    - As a PySpark developer, try to minimize unnecessary wide transformations to improve Spark application performance.
    """)
    return


@app.cell
def _(lake):
    print(f"Partitions after read: {lake.rdd.getNumPartitions()}")
    return


@app.cell
def _(lake, spark):
    spark.conf.set("spark.sql.adaptive.enabled", "false")

    for n in [8, 200]:
        spark.conf.set("spark.sql.shuffle.partitions", n)
        per_customer = lake.groupBy("customer_id").agg(F.sum("quantity").alias("units"))
        perf_time = time.perf_counter()
        per_customer.write.mode("overwrite").parquet(f"data/demo/per_customer_{n}")
        print(f"shuffle partitions {n}: {per_customer.rdd.getNumPartitions()} partitions, {time.perf_counter() - perf_time:.2f}s")

    spark.conf.set("spark.sql.adaptive.enabled", "true")
    return


@app.cell
def _(lake):
    day = lake.where(F.col("order_date") == "2026-10-03")

    print(f"One day: {day.rdd.getNumPartitions()} \nrepartition(4): {day.repartition(4).rdd.getNumPartitions()} \ncoalesce(1): {day.coalesce(1).rdd.getNumPartitions()}")

    (lake.repartition("order_date").write.mode("overwrite").partitionBy("order_date").parquet("data/lake/orders_compact"))
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ### Incremental Loads and Upserts

    - *Upsert*: Insert new and and update existing records
    - *Incremental load*: Add incremental records and not replace the entire data
    """)
    return


@app.cell
def _(ORDERS, products_schema, spark):
    LAKE = "data/lake/orders_current"
    STATE = Path("data/state/loaded_files.json")

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    done = set(json.loads(STATE.read_text())) if STATE.exists() else set()
    files = sorted(str(p) for p in Path("data/raw/orders").glob("orders_*.csv"))
    new = [f for f in files if f not in done]

    print(f"files: {len(files)}\nalready loaded: {len(done)}\nnew: {len(new)}")

    if not new:
        print("Nothing to do")
    else:
        orders_new_df = spark.read.csv(new, header=True, schema=ORDERS)
        batch, rejects = clean_orders(orders_new_df, products_schema)
        batch = batch.withColumn("order_date", F.to_date("order_ts"))

        if Path(LAKE).exists():
            dates = [r.order_date for r in batch.select("order_date").distinct().collect()]
            old = spark.read.parquet(LAKE).where(F.col("order_date").isin(dates))
            merged = latest(old.unionByName(batch), "order_id", "updated_at")
        else:
            merged = batch

        merged = merged.localCheckpoint()
        (
            merged.repartition("order_date")
            .write.mode("overwrite")
            .partitionBy("order_date")
            .parquet(LAKE)
        )

        STATE.parent.mkdir(parents=True, exist_ok=True)
        STATE.write_text(json.dumps(sorted(done | set(new)), indent=1))

        lake_new = spark.read.parquet(LAKE)
        print(
            f"Batch Rows: {batch.count():,}\n"
            f"Lake rows: {lake_new.count():,}\n"
            f"Unique: {lake_new.select('order_id').distinct().count():,}"
        )
        lake_new.groupBy("status").count().orderBy("status").show()
    return


@app.cell
def _():
    # Execute the command and capture stdout/stderr as strings
    result_json = subprocess.run(
        ["cat", "data/state/loaded_files.json"],
        capture_output=True,
        text=True
    )

    # Access the captured output string
    cat_output = result_json.stdout

    # Display cleanly in marimo (or print(du_output) for console output)
    mo.plain_text(cat_output) if result_json.returncode == 0 else mo.plain_text(result_json.stderr)
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    #### Data Quality checks
    """)
    return


@app.function
def check(name, ok, detail):
    print(f"{'PASS' if ok else 'FAIL'} {name} {detail}")
    return ok


@app.function
def run_checks(orders, products):
    s = orders.agg(
        F.count("*").alias("rows"),
        F.countDistinct("order_id").alias("ids"),
        F.expr("count_if(order_id IS NULL OR order_ts IS NULL OR product_id IS NULL)").alias("nulls"),
        F.expr("count_if(quantity IS NULL OR quantity <= 0)").alias("bad_qty"),
        F.expr("count_if(status NOT IN ('paid', 'shipped', 'refunded'))").alias("bad_status"),
        F.max("order_ts").alias("latest"),
    ).first()
    orphans = orders.join(
        other=products,
        on="product_id",
        how="left_anti",
    ).count()
    results = [
        check("not empty", s.rows > 0, f"{s.rows} rows"),
        check("unique order_id", s.rows == s.ids, f"{s.rows - s.ids} duplicates"),
        check("required not null", s.nulls == 0, f"{s.nulls} rows"),
        check("quantity positive", s.bad_qty == 0, f"{s.bad_qty} rows"),
        check("known status", s.bad_status == 0, f"{s.bad_status} rows"),
        check("product exists", orphans == 0, f"{orphans} orphans"),
    ]
    print(f"Latest Order: {s.latest}")
    return all(results)


@app.cell
def _(ORDERS, products_schema, spark):
    # target_path = "data/raw/orders/"

    target_path = "data/lake/orders_current"

    if target_path.startswith("data/raw"):
        df_qty_chk = spark.read.csv(target_path, header=True, schema=ORDERS)
    else:
        if not Path(target_path).exists():
            raise FileNotFoundError(f"Target path does not exist yet: {target_path}")
        df_qty_chk = spark.read.parquet(target_path)

    ok = run_checks(df_qty_chk, products_schema)
    print("QUALITY GATE:", "PASSED" if ok else "FAILED")
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()
