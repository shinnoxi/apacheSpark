import csv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F, Window

# Create session
spark = SparkSession.builder.appName("StudentsAnalysis").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("Spark version:", spark.version)

# Load CSV
raw = spark.read.csv("student-mat.csv", header=True, inferSchema=True, sep=";")

# Add name label and grade out of 100
order = Window.orderBy(F.monotonically_increasing_id())
df = raw.select(
    F.format_string("Student_%03d", F.row_number().over(order)).alias("name"),
    (F.col("G3") * 5).alias("grade"),
    "*"
)
total = df.count()

# Show all records
df.show(total, truncate=False)

# Show schema
df.printSchema()

# Filter grades >= 80
high = df.filter(F.col("grade") >= 80)
high.show(high.count())

# Total students
print("Total students:", total)

# Average grade
print("Average grade:", round(df.agg(F.avg("grade")).first()[0], 2))

# Names and grades only
df.select("name", "grade").show(total)

# Save filtered results
with open("high_students.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(high.columns)
    writer.writerows(high.collect())
print("Saved: high_students.csv")

spark.stop()