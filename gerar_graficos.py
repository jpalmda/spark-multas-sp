import pandas as pd
import matplotlib.pyplot as plt
import os

# Cria a pasta de saída dos gráficos
os.makedirs("graficos", exist_ok=True)

# Configuração visual padrão
plt.rcParams["figure.figsize"] = (10, 6)
plt.rcParams["font.size"] = 11

# ==========================================
# GRÁFICO 1 — Top 10 municípios com mais multas
# ==========================================
df_municipios = pd.read_parquet("resultados/top_municipios")
df_municipios = df_municipios.sort_values("total_multas", ascending=True)

plt.figure()
plt.barh(df_municipios["MUNICIPIO"], df_municipios["total_multas"], color="#2E86AB")
plt.xlabel("Total de multas pagas")
plt.title("Top 10 municípios com mais multas pagas (SP, nov/2025 a jan/2026)")
plt.tight_layout()
plt.savefig("graficos/top_municipios.png", dpi=150)
plt.close()
print("Gráfico 1 salvo: top_municipios.png")

# ==========================================
# GRÁFICO 2 — Evolução mensal
# ==========================================
df_mensal = pd.read_parquet("resultados/evolucao_mensal")
df_mensal["periodo"] = df_mensal["ANO"].astype(str) + "-" + df_mensal["MES"].astype(str).str.zfill(2)
df_mensal = df_mensal.sort_values("periodo")

plt.figure()
plt.plot(df_mensal["periodo"], df_mensal["total_multas"], marker="o", color="#A23B72", linewidth=2)
plt.xlabel("Mês")
plt.ylabel("Total de multas")
plt.title("Evolução mensal de multas pagas")
plt.tight_layout()
plt.savefig("graficos/evolucao_mensal.png", dpi=150)
plt.close()
print("Gráfico 2 salvo: evolucao_mensal.png")

# ==========================================
# GRÁFICO 3 — Distribuição por tipo de veículo (top 8)
# ==========================================
df_veiculo = pd.read_parquet("resultados/por_tipo_veiculo")
df_veiculo = df_veiculo.sort_values("total", ascending=False).head(8)

plt.figure()
plt.pie(
    df_veiculo["total"],
    labels=df_veiculo["TIPO_VEICULO"],
    autopct="%1.1f%%",
    colors=plt.cm.Set2.colors
)
plt.title("Distribuição de multas por tipo de veículo (top 8)")
plt.tight_layout()
plt.savefig("graficos/por_tipo_veiculo.png", dpi=150)
plt.close()
print("Gráfico 3 salvo: por_tipo_veiculo.png")

# ==========================================
# GRÁFICO 4 — Top municípios em infrações perigosas
# ==========================================
df_perigosas = pd.read_parquet("resultados/infracoes_perigosas_por_municipio")
df_perigosas = df_perigosas.sort_values("total_infracoes_perigosas", ascending=True)

plt.figure()
plt.barh(df_perigosas["MUNICIPIO"], df_perigosas["total_infracoes_perigosas"], color="#F18F01")
plt.xlabel("Total de infrações perigosas")
plt.title("Top municípios: infrações de direção perigosa (celular/sinal vermelho)")
plt.tight_layout()
plt.savefig("graficos/infracoes_perigosas.png", dpi=150)
plt.close()
print("Gráfico 4 salvo: infracoes_perigosas.png")

print("\nTodos os gráficos foram salvos na pasta 'graficos/'")