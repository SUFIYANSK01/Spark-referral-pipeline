
# Spark Referral Pipeline

## 1. Project Overview

This project builds a **referral analytics pipeline** using **Apache Spark (PySpark)** and packages it using **Docker** for consistent, reproducible execution.

The pipeline processes referral, user, transaction, and reward data to generate a **final referral report** that can be used by business teams (e.g. Marketing, Growth, Partnerships) to evaluate referral performance and reward validity.

The final output is a CSV report generated outside the Docker container.

---

## 2. Tech Stack

* **Python 3**
* **Apache Spark 3.5 (PySpark)**
* **Docker**
* **CSV data sources**

---

## 3. Project Structure

```
spark_project/
├── Dockerfile
├── main.py
├── requirements.txt
├── README.md
├── data/
│   ├── user_referrals.csv
│   ├── user_logs.csv
│   ├── paid_transactions.csv
│   ├── user_referral_statuses.csv
│   ├── referral_rewards.csv
│   ├── lead_log.csv
│   └── user_referral_logs.csv
└── output/
```

---

## 4. Data Processing Logic (High-Level)

1. Load all CSV files using Spark
2. Clean invalid `null` string values
3. Deduplicate logs and leads
4. Join all relevant datasets
5. Apply business logic:

   * Referral source classification
   * Timezone conversion
   * Reward eligibility validation (fraud logic)
6. Generate final report
7. Export result as CSV

---

## 5. Running Instructions

### Prerequisites

* Docker Desktop installed and running
* Minimum 4 GB RAM allocated to Docker

### Build the Docker Image

From the project root directory:

```bash
docker build -t spark_pipeline .
```

### Run the Container and Generate Report

```bash
docker run --rm -v "%cd%/output:/app/output" spark_pipeline
```

### Output Location

The report will be generated on your local machine at:

```
output/final_report/
```

> Spark writes CSV output as a **folder** containing one or more `part-0000*.csv` files and a `_SUCCESS` file.

### Viewing the Report

Open the `part-0000*.csv` file using:

* Microsoft Excel
* Google Sheets
* VS Code
* Any CSV viewer

---

## 6. Data Dictionary (Final Report)

| Column Name              | Description (Business Friendly) | Data Type | Notes                              |
| ------------------------ | ------------------------------- | --------- | ---------------------------------- |
| referral_details_id      | Unique row identifier           | Integer   | Auto-generated                     |
| referral_id              | Unique referral ID              | String    | Source system ID                   |
| referral_source          | Where referral originated       | String    | e.g. User Sign Up, Lead            |
| referral_source_category | Online or Offline referral      | String    | Derived logic                      |
| referral_at              | Referral creation time          | Datetime  | Converted to local timezone        |
| referrer_id              | Referrer user ID                | String    | Existing user                      |
| referrer_name            | Referrer full name              | String    | Capitalized                        |
| referrer_phone_number    | Referrer phone number           | String    | Masking not applied                |
| referrer_homeclub        | Referrer home club              | String    | Gym / branch                       |
| referee_id               | Referred user / lead ID         | String    | New user                           |
| referee_name             | Referred person name            | String    | If available                       |
| referee_phone            | Referred phone number           | String    | If available                       |
| referral_status          | Referral status                 | String    | Berhasil, Menunggu, Tidak Berhasil |
| num_reward_days          | Reward days granted             | Integer   | 0 if not eligible                  |
| transaction_id           | Transaction ID                  | String    | If exists                          |
| transaction_status       | Payment status                  | String    | PAID / UNPAID                      |
| transaction_at           | Transaction time                | Datetime  | Local timezone                     |
| transaction_location     | Transaction club/location       | String    | Branch code                        |
| transaction_type         | Type of transaction             | String    | New / Renewal                      |
| updated_at               | Last update timestamp           | Datetime  | System field                       |
| reward_granted_at        | Reward issue date               | Datetime  | From logs                          |
| is_business_logic_valid  | Reward validity flag            | Boolean   | Fraud detection logic              |

---

## 7. Business Logic – Reward Validation

A referral is marked as **valid** when:

* Reward days > 0
* Referral status is **Berhasil (Successful)**
* Transaction status is **PAID**
* Transaction date is after referral date
* Referrer account is not deleted

All other cases are marked as **invalid**.

---

## 8. Script Documentation

The `main.py` script is fully commented and contains:

* Data loading helpers
* Deduplication using Spark window functions
* Timezone normalization
* Business rule validation
* Final output formatting

Each transformation step is clearly separated and documented for readability.

---

## 9. Security & Credentials

* No credentials are stored in the code
* No cloud storage keys are embedded
* Local Docker execution only

If uploading results to cloud storage (e.g. S3, GCS), credentials must be configured
externally using environment variables or IAM roles.

---

## 10. Notes for Reviewers

* Spark CSV output is a directory by design
* Docker ensures environment consistency
* Pipeline is scalable for large datasets

---

## 11. Author

Prepared for technical assessment and business analytics review.
=======
# Spark-referral-pipeline
>>>>>>> 03bfc06f8add3419b23869ae1d6ad82e5ecccfdb
