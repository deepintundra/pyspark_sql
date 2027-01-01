from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, desc, max, sum, lag, concat, lit
from pyspark.sql.window import Window
from pyspark import SparkFiles

spark = SparkSession.builder.appName("test").getOrCreate()

path = 'file:///home/arctic/netology/scripts/apache_spark/covid-data.csv'
df = spark.read.option('inferSchema', 'true').option('header', 'true').csv(path)
# df.show()

# selection & filtrarion
# Выберите 15 стран с наибольшим процентом переболевших на 31 марта
# (в выходящем датасете необходимы колонки: iso_code, страна, процент переболевших)
#
df = df.withColumn(
    'percent_cases',
    col('total_cases_per_million') / 10000
)

# df.select('iso_code', 'location', 'percent_cases')
df_march = df.filter(col('date') == '2021-03-31')
df_march.select('iso_code', 'location', 'percent_cases').sort(F.col('percent_cases').desc()).limit(15).show()

# Top 10 стран с максимальным зафиксированным кол-вом новых случаев за последнюю
# неделю марта 2021 в отсортированном порядке по убыванию
# (в выходящем датасете необходимы колонки: число, страна, кол-во новых случаев)

df_last_week = df.select('date', 'location', 'new_cases').filter((col('date') >= '2021-03-25') & (col('date') <= '2021-03-31'))

df_task_2 = df_last_week.groupBy('location').agg(sum('new_cases').alias('new_cases_count')).sort(F.col('new_cases_count').desc()).limit(10)

df_task_2 = df_task_2.withColumn('число', lit('2021-03-25 - 2021-03-31')) \
    .select(col('число'), col('location').alias('страна'),
        col('new_cases_count').alias('кол-во новых случаев сегодня'))

df_task_2.show()
# ==================================================================

# Посчитайте изменение случаев относительно предыдущего дня в России за последнюю неделю
# марта 2021. (например: в россии вчера было 9150, сегодня 8763, итог: -387)
# (в выходящем датасете необходимы колонки:
# число, кол-во новых случаев вчера, кол-во новых случаев сегодня, дельта)

df_last_march_week = df.filter((col('date') >= '2021-03-25') & (col('date') <= '2021-03-31'))
df_rus = df_last_march_week.select('location', 'date', 'new_cases').where(F.col('location').startswith("Rus"))
# df_rus.show()

window_spec_lag = Window.partitionBy('location').orderBy('date')

df_task_3 = df_rus.withColumn('new_cases_yesterday', lag('new_cases', 1).over(window_spec_lag)) \
    .withColumn('delta', col('new_cases') - col('new_cases_yesterday'))

df_task_3 = df_task_3.select(col('date').alias('число'),
        col('new_cases_yesterday').alias('кол-во новых случаев вчера'),
        col('new_cases').alias('кол-во новых случаев сегодня'),
        col('delta').alias('дельта'))

df_task_3.show()
