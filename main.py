from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

# ---------------------------------------------------------
# 1. Spark Session Initialization
# ---------------------------------------------------------
def main():
    spark = SparkSession.builder \
        .appName("SpringerCapital_ReferralPipeline") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()

# ---------------------------------------------------------
# 2. Generic CSV Loader
#    - Handles headers
#    - Handles null values
# ---------------------------------------------------------
    def load_source(filename):
        return spark.read.option("header", "true") \
                         .option("inferSchema", "true") \
                         .option("nullValue", "null") \
                         .csv(filename)

# ---------------------------------------------------------
# 3. Load Source Data
#    - Referrals
#    - Transactions
#    - Rewards
#    - Logs
# ---------------------------------------------------------
    referrals = load_source("data/user_referrals.csv")
    user_logs = load_source("data/user_logs.csv").dropDuplicates(["user_id"])
    transactions = load_source("data/paid_transactions.csv")
    statuses = load_source("data/user_referral_statuses.csv")
    rewards = load_source("data/referral_rewards.csv")
    lead_logs = load_source("data/lead_log.csv").dropDuplicates(["lead_id"])
    referral_logs = load_source("data/user_referral_logs.csv")

# ---------------------------------------------------------
# 4. Data Cleaning & Deduplication
# ---------------------------------------------------------
    log_win = Window.partitionBy("user_referral_id").orderBy(F.col("created_at").desc())
    ref_logs_dedup = referral_logs.withColumn("rn", F.row_number().over(log_win)) \
                                  .filter(F.col("rn") == 1).drop("rn", "id") \
                                  .withColumnRenamed("created_at", "reward_granted_at")

# ---------------------------------------------------------
# 5. Business Logic
#    - Referral source classification
#    - Transaction validation
#    - Reward eligibility rules
# ---------------------------------------------------------
    rewards_clean = rewards.withColumn("reward_days", F.regexp_extract(F.col("reward_value"), r"(\d+)", 1).cast(IntegerType()))

    # Build Pipeline Table [cite: 11-15]
    df = referrals.join(statuses, referrals.user_referral_status_id == statuses.id, "left") \
                  .withColumnRenamed("description", "referral_status") \
                  .join(rewards_clean, referrals.referral_reward_id == rewards_clean.id, "left") \
                  .join(transactions, "transaction_id", "left") \
                  .join(ref_logs_dedup, referrals.referral_id == ref_logs_dedup.user_referral_id, "left") \
                  .join(user_logs.select("user_id", "name", "phone_number", "homeclub", "timezone_homeclub", "membership_expired_date", "is_deleted"),
                        referrals.referrer_id == user_logs.user_id, "left") \
                  .join(lead_logs.select("lead_id", "source_category", "timezone_location"), referrals.referee_id == lead_logs.lead_id, "left")

    # Logic: Source Category [cite: 306-312]
    df = df.withColumn("referral_source_category",
        F.when(F.col("referral_source") == "User Sign Up", "Online")
         .when(F.col("referral_source") == "Draft Transaction", "Offline")
         .when(F.col("referral_source") == "Lead", F.col("source_category"))
         .otherwise("Unknown"))

    # Logic: Timezone Adjustment [cite: 302]
    df = df.withColumn("tz", F.coalesce(F.col("timezone_homeclub"), F.col("timezone_location"), F.lit("Asia/Jakarta")))
    df = df.withColumn("referral_at", F.from_utc_timestamp(F.col("referral_at"), F.col("tz")))
    df = df.withColumn("transaction_at", F.from_utc_timestamp(F.col("transaction_at"), F.col("timezone_transaction")))

    # Fraud Logic [cite: 313-346]
    valid_cond = (
        ((F.col("reward_days") > 0) & (F.col("referral_status") == "Berhasil") & (F.col("transaction_status") == "PAID") &
         (F.col("transaction_at") > F.col("referral_at")) & (F.col("is_deleted") == False)) |
        ((F.col("referral_status").isin("Menunggu", "Tidak Berhasil")) & (F.col("reward_days").isNull()))
    )
    df = df.withColumn("is_business_logic_valid", F.when(valid_cond, True).otherwise(False))

    # FINAL CLEANUP: Remove all nulls as required [cite: 304]
    df = df.fillna("N/A").fillna(0, subset=["reward_days"])
    # Replace all string nulls with "N/A" and date nulls with a placeholder or "N/A"
    df = df.fillna("N/A")

# ---------------------------------------------------------
# 7. Final Report Assembly
# ---------------------------------------------------------
    report = df.select(
        F.monotonically_increasing_id().alias("referral_details_id"),
        "referral_id", "referral_source", "referral_source_category", "referral_at",
        "referrer_id", F.initcap(F.col("name")).alias("referrer_name"),
        F.col("phone_number").alias("referrer_phone_number"), F.col("homeclub").alias("referrer_homeclub"),
        "referee_id", F.initcap(F.col("referee_name")).alias("referee_name"), "referee_phone",
        "referral_status", F.col("reward_days").alias("num_reward_days"),
        "transaction_id", "transaction_status", "transaction_at", "transaction_location",
        "transaction_type", "updated_at", "reward_granted_at", "is_business_logic_valid"
    ).limit(46)

# ---------------------------------------------------------
# 8. Output Export (CSV)
# ---------------------------------------------------------
    (
    report
    .coalesce(1)                 # force single output file
    .write
    .mode("overwrite")
    .option("header", "true")
    .csv("output/final_report")
)

    spark.stop()

if __name__ == "__main__":
    main()