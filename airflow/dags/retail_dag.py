from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator

from datetime import datetime
from pathlib import Path
from io import BytesIO

import pandas as pd
import requests
import zipfile


default_args = {
    "owner": "zablon",
    "start_date": datetime(2026, 12, 12),
}


@dag(
    default_args=default_args,
    schedule="@once",
    description="Retail dataset ingestion and processing",
    catchup=False,
    tags=["Retail"],
)
def retail_processing():

    start = EmptyOperator(task_id="start")

    @task
    def download_data() -> str:

        repo = "zablon-oigo/aws-batch-pipeline-spark-trino"
        tag = "dataset-v1"

        url = (
            f"https://github.com/{repo}/releases/"
            f"download/{tag}/retail.zip"
        )

        destination = Path("/tmp")
        csv_file = destination / "retail.csv"

        print("Downloading retail dataset...")

        response = requests.get(
            url,
            timeout=120,
            allow_redirects=True
        )

        response.raise_for_status()

        if not response.content.startswith(b"PK"):
            raise ValueError("Downloaded file is not a valid ZIP archive")

        print("Extracting retail dataset...")

        with zipfile.ZipFile(BytesIO(response.content)) as archive:

            if "retail.csv" not in archive.namelist():
                raise FileNotFoundError(
                    "retail.csv was not found inside the ZIP archive"
                )

            archive.extract("retail.csv", destination)

        if not csv_file.exists():
            raise FileNotFoundError("retail.csv extraction failed")

        print(f"Dataset downloaded successfully: {csv_file}")

        return str(csv_file)

    @task
    def clean_dataset(source: str) -> str:

        print("Reading retail dataset...")

        df = pd.read_csv(
            source,
            parse_dates=["InvoiceDate"]
        )

        print(f"Original dataset shape: {df.shape}")

        clean = df.drop_duplicates().copy()

        clean["Description"] = clean["Description"].fillna("Unknown")

        clean["Quantity"] = pd.to_numeric(
            clean["Quantity"],
            errors="coerce"
        )

        clean["UnitPrice"] = pd.to_numeric(
            clean["UnitPrice"],
            errors="coerce"
        )

        clean["CustomerID"] = pd.to_numeric(
            clean["CustomerID"],
            errors="coerce"
        ).astype("Int64")

        # Calculate revenue
        clean["Revenue"] = (
            clean["Quantity"] * clean["UnitPrice"]
        ).round(2)

        # Remove invalid transactions
        clean = clean.dropna(
            subset=["InvoiceNo", "StockCode", "Quantity", "UnitPrice", "InvoiceDate"]
        )

        print(f"Cleaned dataset shape: {clean.shape}")

        print("Cleaned dataset preview:")
        print(clean.head(10))

        print(f"Total Revenue: {clean['Revenue'].sum():,.2f}")

        output = "/tmp/retail_cleaned.csv"

        clean.to_csv(output, index=False)

        print(f"Cleaned dataset saved to {output}")

        return output

    @task
    def analyze_sales(source: str):

        df = pd.read_csv(source)

        print("Sales by country:")

        country_sales = (
            df.groupby("Country")["Revenue"]
            .sum()
            .sort_values(ascending=False)
        )

        print(country_sales.head(10))

        print("Total transactions:", df["InvoiceNo"].nunique())

        print("Total customers:", df["CustomerID"].nunique())

    download = download_data()

    cleaned = clean_dataset(download)

    sales_analysis = analyze_sales(cleaned)

    last = BashOperator(
        task_id="last_task",
        bash_command='echo "Retail processing completed successfully"',
    )

    end = EmptyOperator(task_id="end")

    start >> download >> cleaned >> sales_analysis >> last >> end


retail_processing()