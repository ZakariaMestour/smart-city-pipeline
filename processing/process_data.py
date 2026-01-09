from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, desc

def main():
    # Configuration Spark avec le driver Postgres
    spark = SparkSession.builder \
        .appName("SmartCityTrafficAnalysis") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.5.0") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # 1. Lecture Raw (HDFS)
    raw_path = "hdfs://namenode:9000/data/raw/traffic/date=*/zone=*/*.json"
    try:
        df = spark.read.json(raw_path)
    except:
        print("Pas de données trouvées.")
        return

    # 2. Calcul des KPIs
    traffic_stats = df.groupBy("zone", "road_type").agg(
        count("sensor_id").alias("total_measurements"),
        avg("vehicle_count").alias("avg_vehicle_count"),
        avg("average_speed").alias("avg_speed"),
        avg("occupancy_rate").alias("avg_occupancy")
    )

    # 3. Sauvegarde HDFS (Analytics Zone - Parquet)
    print("Sauvegarde HDFS (Parquet)...")
    traffic_stats.write.mode("overwrite").parquet("hdfs://namenode:9000/data/analytics/traffic_stats")

    # 4. Sauvegarde PostgreSQL (Pour Grafana)
    print("Sauvegarde PostgreSQL...")
    
    # Configuration JDBC
    jdbc_url = "jdbc:postgresql://postgres:5432/traffic_db"
    properties = {
        "user": "smartcity",
        "password": "smartpassword",
        "driver": "org.postgresql.Driver"
    }

    # On écrit la table 'traffic_stats' dans Postgres
    traffic_stats.write.jdbc(url=jdbc_url, table="traffic_stats", mode="overwrite", properties=properties)

    print("Terminé !")
    spark.stop()

if __name__ == "__main__":
    main()