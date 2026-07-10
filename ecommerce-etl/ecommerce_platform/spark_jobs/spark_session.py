from pyspark.sql import SparkSession

from ingestion.logger import logger

spark = SparkSession.builder\
        .appName("Ecommer ETL")\
        .master("local[2]")\
        .config("spark.driver.memory", "1g")\
        .config("spark.executor.memory", "1g")\
        .config("spark.local.dir", "C:/SparkLocalTemp")\
        .config("spark.sql.shuffle.partitions", "4")\
        .config("spark.jars",
                r"C:\spark\jars\mysql-connector-j-9.7.0.jar")\
        .getOrCreate()

logger.info("Spark Session Created")