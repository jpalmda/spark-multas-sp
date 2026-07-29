from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, desc, row_number
from pyspark.sql.window import Window

# ==========================================
# ETAPA 1 — Criar a sessão do Spark
# ==========================================

spark = SparkSession.builder \
    .appName("AnaliseMultasDetranSP") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ==========================================
# ETAPA 2 — Ler TODOS os CSVs da pasta de uma vez
# ==========================================

df = spark.read.csv(
    "dados_brutos/multas_*.csv",
    header=True,
    inferSchema=True
)

print(f"Total de registros carregados: {df.count()}")
print("Schema (estrutura) dos dados:")
df.printSchema()

# ==========================================
# ETAPA 3 — Agregações principais
# ==========================================

# 3.1 - Top 10 municípios com mais multas pagas
top_municipios = (
    df.groupBy("MUNICIPIO")
    .agg(count("*").alias("total_multas"))
    .orderBy(desc("total_multas"))
    .limit(10)
)
print("Top 10 municípios com mais multas pagas:")
top_municipios.show(truncate=False)

# 3.2 - Top 10 infrações mais comuns
top_infracoes = (
    df.groupBy("DESCRICAO_INFRACAO")
    .agg(count("*").alias("total_ocorrencias"))
    .orderBy(desc("total_ocorrencias"))
    .limit(10)
)
print("Top 10 infrações mais comuns:")
top_infracoes.show(truncate=False)

# 3.3 - Distribuição por tipo de veículo
por_tipo_veiculo = (
    df.groupBy("TIPO_VEICULO")
    .agg(count("*").alias("total"))
    .orderBy(desc("total"))
)
print("Multas por tipo de veículo:")
por_tipo_veiculo.show(truncate=False)

# ==========================================
# ETAPA 4 — Explorando mais a fundo
# ==========================================

# 4.1 - Evolução mês a mês
por_mes = (
    df.groupBy("ANO", "MES")
    .agg(count("*").alias("total_multas"))
    .orderBy("ANO", "MES")
)
print("Evolução de multas por mês:")
por_mes.show()

# 4.2 - Infração #1 de cada tipo de veículo (window function)
infracao_por_veiculo = (
    df.groupBy("TIPO_VEICULO", "DESCRICAO_INFRACAO")
    .agg(count("*").alias("total"))
)

janela = Window.partitionBy("TIPO_VEICULO").orderBy(desc("total"))
top_por_veiculo = (
    infracao_por_veiculo
    .withColumn("ranking", row_number().over(janela))
    .filter(col("ranking") == 1)
    .drop("ranking")
)
print("A infração #1 de cada tipo de veículo:")
top_por_veiculo.orderBy(desc("total")).show(20, truncate=False)

# 4.3 - Multas de veículos com placa de outro estado
fora_de_sp = df.filter(col("UF_PLACA_VEICULO") != "SP")
total_fora_sp = fora_de_sp.count()
total_geral = df.count()
percentual = (total_fora_sp / total_geral) * 100
print(f"Multas de veículos com placa de fora de SP: {total_fora_sp} ({percentual:.2f}% do total)")

top_estados_fora = (
    fora_de_sp.groupBy("UF_PLACA_VEICULO")
    .agg(count("*").alias("total"))
    .orderBy(desc("total"))
    .limit(10)
)
print("Top 10 estados (fora de SP) com mais multas em SP:")
top_estados_fora.show()

# 4.4 - Infrações de direção perigosa (celular, sinal vermelho)
infracoes_perigosas = df.filter(
    col("DESCRICAO_INFRACAO").contains("celular") |
    col("DESCRICAO_INFRACAO").contains("sinal vermelho") |
    col("DESCRICAO_INFRACAO").contains("Avancar")
)

por_municipio_perigosas = (
    infracoes_perigosas.groupBy("MUNICIPIO")
    .agg(count("*").alias("total_infracoes_perigosas"))
    .orderBy(desc("total_infracoes_perigosas"))
    .limit(10)
)
print("Top 10 municípios com mais infrações de direção perigosa (celular/sinal vermelho):")
por_municipio_perigosas.show(truncate=False)

# ==========================================
# ETAPA 5 — Salvar todos os resultados em Parquet
# ==========================================

top_municipios.write.mode("overwrite").parquet("resultados/top_municipios")
top_infracoes.write.mode("overwrite").parquet("resultados/top_infracoes")
por_tipo_veiculo.write.mode("overwrite").parquet("resultados/por_tipo_veiculo")
por_mes.write.mode("overwrite").parquet("resultados/evolucao_mensal")
top_por_veiculo.write.mode("overwrite").parquet("resultados/top_infracao_por_veiculo")
top_estados_fora.write.mode("overwrite").parquet("resultados/top_estados_fora_sp")
por_municipio_perigosas.write.mode("overwrite").parquet("resultados/infracoes_perigosas_por_municipio")

print("Todos os resultados salvos em 'resultados/'")

spark.stop()