package batch;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.*;

public class RetailETL {

    public static void main(String[] args) {

        if (args.length < 2) {
            throw new IllegalArgumentException(
                "Usage: RetailETL <input-path> <output-path>"
            );
        }

        String inputPath = args[0];
        String outputPath = args[1];

        SparkSession spark = SparkSession.builder()
                .appName("Retail-Batch-ETL")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        try {

            Dataset<Row> retail = spark.read()
                    .option("header", "true")
                    .option("inferSchema", "false")
                    .option("mode", "PERMISSIVE")
                    .option("nullValue", "")
                    .csv(inputPath);

            System.out.println("Original Dataset:");

            retail.printSchema();
            retail.show(10, false);


            Dataset<Row> clean = retail
                    .dropDuplicates()
                    .withColumn(
                            "Quantity",
                            col("Quantity").cast("integer")
                    )
                    .withColumn(
                            "UnitPrice",
                            col("UnitPrice").cast("double")
                    )
                    .withColumn(
                            "CustomerID",
                            col("CustomerID").cast("long")
                    )
                    .withColumn(
                            "InvoiceDate",
                            to_timestamp(
                                    col("InvoiceDate"),
                                    "yyyy-MM-dd HH:mm:ss"
                            )
                    )
                    .withColumn(
                        "Description",
                        coalesce(
                                trim(col("Description")),
                                lit("Unknown")
                        )
                        );

            clean = clean
                    .filter(col("InvoiceNo").isNotNull())
                    .filter(col("StockCode").isNotNull())
                    .filter(col("Quantity").isNotNull())
                    .filter(col("Quantity").gt(0))
                    .filter(col("UnitPrice").isNotNull())
                    .filter(col("UnitPrice").geq(0))
                    .filter(col("InvoiceDate").isNotNull());

            clean = clean
                    .withColumn(
                            "Revenue",
                            round(
                                    col("Quantity").multiply(col("UnitPrice")),
                                    2
                            )
                    )
                    .withColumn(
                            "InvoiceYear",
                            year(col("InvoiceDate"))
                    )
                    .withColumn(
                            "InvoiceMonth",
                            month(col("InvoiceDate"))
                    );

            System.out.println("Cleaned Retail Dataset:");

            clean.printSchema();
            clean.show(10, false);


            Dataset<Row> countrySales = clean
                    .groupBy("Country")
                    .agg(
                            sum("Revenue").alias("TotalRevenue"),
                            sum("Quantity").alias("TotalQuantity"),
                            countDistinct("InvoiceNo").alias("TotalInvoices"),
                            countDistinct("CustomerID").alias("TotalCustomers")
                    )
                    .orderBy(desc("TotalRevenue"));

            System.out.println("Country Sales:");

            countrySales.show(20, false);


            Dataset<Row> monthlySales = clean
                    .groupBy("InvoiceYear", "InvoiceMonth")
                    .agg(
                            sum("Revenue").alias("TotalRevenue"),
                            sum("Quantity").alias("TotalQuantity"),
                            countDistinct("InvoiceNo").alias("TotalInvoices")
                    )
                    .orderBy("InvoiceYear", "InvoiceMonth");

            System.out.println("Monthly Sales:");

            monthlySales.show(20, false);

            clean.write()
                    .mode("overwrite")
                    .partitionBy("InvoiceYear", "InvoiceMonth")
                    .parquet(outputPath + "/transactions/");

            countrySales.write()
                    .mode("overwrite")
                    .parquet(outputPath + "/country_sales/");

            monthlySales.write()
                    .mode("overwrite")
                    .parquet(outputPath + "/monthly_sales/");

            System.out.println("Retail ETL completed successfully");

        } finally {

            spark.stop();

        }
    }
}