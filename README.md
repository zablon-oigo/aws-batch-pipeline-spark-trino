## Building a Cost-Efficient Cloud-Native Batch Data Lakehouse with Airflow, Spark on Kubernetes, AWS Glue, Trino, and Terraform

![Kubernetes](https://img.shields.io/badge/Kubernetes-1.28+-326CE5?logo=kubernetes&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.x-017CEE?logo=apacheairflow&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Spark Operator](https://img.shields.io/badge/Spark%20Operator-2.6.1-E25A1C?logo=apachespark&logoColor=white)
![Java](https://img.shields.io/badge/Java-17+-orange?logo=openjdk&logoColor=white)
![Maven](https://img.shields.io/badge/Maven-3.8+-C71A36?logo=apachemaven&logoColor=white)
![Amazon S3](https://img.shields.io/badge/Amazon%20S3-Object%20Storage-569A31?logo=amazons3&logoColor=white)
![AWS Glue](https://img.shields.io/badge/AWS%20Glue-Data%20Catalog-FF9900?logo=amazonaws&logoColor=white)
![Trino](https://img.shields.io/badge/Trino-SQL%20Engine-DD00A1?logo=trino&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-1.x-844FBA?logo=terraform&logoColor=white)
![Helm](https://img.shields.io/badge/Helm-3.x-0F1689?logo=helm&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)

This project demonstrates how to build a cloud-native batch data lakehouse running on Kubernetes. It combines Apache Airflow for workflow orchestration, Apache Spark for distributed data processing, Amazon S3 for data storage, AWS Glue for metadata management, and Trino for SQL analytics.

The pipeline automates the ingestion of retail transaction data, transforms raw CSV files into partitioned Parquet datasets using Java and Spark, registers the resulting datasets in the AWS Glue Data Catalog, and makes them available for analytical queries through Trino.

---

### Architecture Diagram


### Deployment

#### 1. Provision Infrastructure

Initialize Terraform and provision the required infrastructure

```bash
cd iac

terraform init
terraform apply
```

#### 2. Deploy Apache Airflow

Deploy Airflow using Helm and the project's custom values

```bash
helm upgrade --install airflow apache-airflow/airflow \
  --namespace airflow \
  --values airflow/airflow-values.yaml
```

#### 3. Verify Airflow DAGs

Check that the DAG files are available inside the DAG processor

```bash
kubectl exec -n airflow deployment/airflow-dag-processor -- \
  ls -lah /opt/airflow/dags
```

List registered DAGs:

```bash
kubectl exec -n airflow deployment/airflow-scheduler -- \
  airflow dags list
```

#### 4. Verify AWS Connection

Check that the AWS connection is registered in Airflow

```bash
kubectl get pods -n airflow
kubectl exec -it deployment/airflow-api-server -n airflow -- airflow connections get aws_conn
kubectl exec -it deployment/airflow-api-server -n airflow -- airflow variables get s3_bucket
```


#### 5. Verify Kubernetes Permissions

Airflow requires permission to create and monitor SparkApplications in the spark-apps namespace

```bash
kubectl auth can-i create sparkapplications.sparkoperator.k8s.io \
  -n spark-apps \
  --as=system:serviceaccount:airflow:spark
```

The expected result is:

```text
yes
```

#### 6. Deploy the Spark Operator

Install the Spark Kubernetes Operator using Helm

```bash
helm upgrade --install spark-operator spark-operator/spark-operator \
  --namespace spark-apps \
  --create-namespace \
  --version 2.6.1 \
  --set 'spark.jobNamespaces={spark-apps}' \
  --wait
```

#### 7. Verify S3 Data

List available S3 buckets:

```bash
aws s3 ls
```

Inspect the processed retail datasets:

```bash
aws s3 ls s3://<bucket_name>/processed/retail/ --recursive
```

The processed datasets are stored in Parquet format and organized into separate analytical outputs

#### 8. Deploy Trino

Deploy Trino using the project's catalog and Kubernetes configuration

```bash
helm upgrade --install trino trino/trino \
  --namespace query-engine \
  -f trino/trino.yaml
```

#### 9. Connect to Trino

Open a Trino CLI session inside the Kubernetes cluster:

```bash
kubectl exec -it -n query-engine deploy/trino-cli -- \
  trino --server http://trino:8080 \
  --catalog retail \
  --schema retail_db
```


#### Data Analytics

Once the Glue crawler has registered the processed datasets in the catalog, query them through Trino

#### Inspect Available Tables

```sql
SHOW TABLES;
```

#### Transactions

Retrieve sample transaction records:

```sql
SELECT *
FROM transactions
LIMIT 10;
```

#### Country Sales

Analyze sales performance by country:

```sql
SELECT *
FROM country_sales
ORDER BY totalrevenue DESC
LIMIT 10;
```

#### Monthly Sales

Explore monthly sales trends:

```sql
SELECT *
FROM monthly_sales
ORDER BY invoiceyear, invoicemonth;
```

### Updating Deployments

####  Update Airflow

After changing Helm values:

```bash
helm upgrade airflow apache-airflow/airflow \
  --namespace airflow \
  -f airflow/airflow-values.yaml
```

If component restarts are necessary:

```bash
kubectl rollout restart deployment/airflow-api-server \
  deployment/airflow-scheduler \
  deployment/airflow-dag-processor \
  -n airflow

kubectl rollout restart statefulset/airflow-worker \
  statefulset/airflow-triggerer \
  -n airflow
```

#### Update Trino

Apply configuration changes:

```bash
helm upgrade trino trino/trino \
  --namespace query-engine \
  -f trino/trino.yaml
```

Restart the Trino components if required:

```bash
kubectl rollout restart deployment/trino-coordinator \
  deployment/trino-worker \
  -n query-engine
```
