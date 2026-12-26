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

# Filtered students
high = df.filter(F.col("grade") >= 80)
high.select("name", "grade").show(high.count())

# Count and average
print("Total students:", total)
print("Average grade:", round(df.agg(F.avg("grade")).first()[0], 2))

spark.stop()
