To migrate data from an **on-premises Oracle EDW (Enterprise Data Warehouse)** to **Databricks**, you can use **PySpark JDBC** to read the Oracle table and then write the data into a Databricks Delta table.

## **1. Read data from on-prem Oracle using JDBC**

```
jdbc_url = "jdbc:oracle:thin:@//<server>:1521/<service_name>"connection_properties = {    "user": "<username>",    "password": "<password>",    "driver": "oracle.jdbc.OracleDriver"}df = spark.read.jdbc(    url=jdbc_url,    table="EDW_SCHEMA.EMPLOYEE",    properties=connection_properties)display(df)
```

**Explanation:**

- `server`: On-prem Oracle database hostname or IP.
- `1521`: Default Oracle listener port.
- `service_name`: Oracle database service name.
- `EDW_SCHEMA.EMPLOYEE`: Source table in Oracle.
- `oracle.jdbc.OracleDriver`: Oracle JDBC driver class.

## **2. Write data into a Databricks Delta table**

```
df.write \    .format("delta") \    .mode("overwrite") \    .saveAsTable("catalog.schema.employee")
```

This creates or overwrites the Databricks table with data extracted from your on-prem Oracle EDW.

## **3. Verify the migrated data**

```
SELECT COUNT(*)
FROM catalog.schema.employee;
```

You can also compare the row count between Oracle and Databricks to validate the migration.

## **4. For large Oracle EDW tables — parallel JDBC read**

For large tables containing millions of records, use JDBC partitioning to read data in parallel.

```
df = spark.read.format("jdbc") \    .option("url", jdbc_url) \    .option("dbtable", "EDW_SCHEMA.EMPLOYEE") \    .option("user", db_user) \    .option("password", db_password) \    .option("driver", "oracle.jdbc.OracleDriver") \    .option("partitionColumn", "EMPLOYEE_ID") \    .option("lowerBound", "1") \    .option("upperBound", "1000000") \    .option("numPartitions", "8") \    .load()
```

**Explanation:**

| Option            | Purpose                                        |
| ----------------- | ---------------------------------------------- |
| `partitionColumn` | Column used to divide data into partitions     |
| `lowerBound`      | Lower bound used to calculate partition ranges |
| `upperBound`      | Upper bound used to calculate partition ranges |
| `numPartitions`   | Number of JDBC partitions (8 here)             |

**Important:** `lowerBound` and `upperBound` are used to calculate partition ranges, not to filter records. The partition column should be numeric, date, or timestamp.

## **5. Important points for real Oracle-to-Databricks migration**

- **Network connectivity:** Databricks compute must be able to connect to your on-prem Oracle database through a secure network connection, such as VPN or ExpressRoute.
- **Credentials:** Use Azure Key Vault, Databricks secrets, or HashiCorp Vault instead of hardcoding passwords.
- **JDBC driver:** Ensure a compatible Oracle JDBC driver (such as `ojdbc11.jar`) is installed and supported by your Databricks runtime.
- **Large tables:** Use JDBC partitioning for faster data extraction, but limit the number of concurrent connections to avoid overloading Oracle.
- **Data types:** Validate Oracle `NUMBER`, `DATE`, `TIMESTAMP`, `CLOB`, and other data types when converting to Delta tables.
- **Incremental loads:** For ongoing migration or synchronization, use an appropriate change-tracking mechanism, such as a reliable last-updated column or Oracle CDC.

## **6. Overall migration flow**

**On-prem Oracle EDW**

EDW_SCHEMA.EMPLOYEE

Secure network + JDBC connection

**Databricks Notebook (PySpark)**

Read Oracle table into Spark DataFrame

df.write.format("delta")

**Databricks Delta Table**

catalog.schema.employee

**Important for production:** The example above is a full-load migration using `overwrite`. For very large EDW tables, consider an initial bulk load followed by incremental loads using `MERGE INTO`, rather than reloading the complete table every time.
