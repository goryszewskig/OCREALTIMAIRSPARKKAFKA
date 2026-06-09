import os
from datetime import datetime
from pyspark.sql import SparkSession

# Reads the parquet output back from S3, prints it, AND saves a summary
# to output/verification_report.txt in the repo so results are visible on GitHub.

access_key = os.environ.get("AWS_ACCESS_KEY")
secret_key = os.environ.get("AWS_SECRET_KEY")
bucket = os.environ.get("AWS_BUCKET")  # e.g. s3a://your-bucket

spark = (SparkSession.builder
         .appName("VerifyParquet")
         .config("spark.hadoop.fs.s3a.access.key", access_key)
         .config("spark.hadoop.fs.s3a.secret.key", secret_key)
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(f"{bucket}/output/")

row_count = df.count()
schema_str = df._jdf.schema().treeString()
sample_rows = df._jdf.showString(20, 0, False)

# Build the report text
report = []
report.append("Parquet Verification Report")
report.append(f"Generated: {datetime.utcnow().isoformat()}Z")
report.append("=" * 50)
report.append(f"\nROW COUNT: {row_count}\n")
report.append("SCHEMA:")
report.append(schema_str)
report.append("\nSAMPLE ROWS:")
report.append(sample_rows)
report_text = "\n".join(report)

# Print to console
print(report_text)

# Save into the repo's output/ folder (the project root is mounted at /home)
output_dir = "/home/output"
os.makedirs(output_dir, exist_ok=True)
with open(os.path.join(output_dir, "verification_report.txt"), "w", encoding="utf-8") as f:
    f.write(report_text)

print(f"\nReport saved to {output_dir}/verification_report.txt")

spark.stop()
