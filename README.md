# Análise de Multas de Trânsito — DETRAN-SP (Apache Spark)

Pipeline de processamento distribuído com Apache Spark, analisando quase 1 milhão de registros reais de multas pagas no estado de São Paulo (nov/2025 a jan/2026).

## Problema resolvido
Processar e analisar múltiplos arquivos de dados públicos de trânsito (que juntos somam ~100MB) de forma eficiente, extraindo padrões sobre municípios, tipos de infração e veículos.

## Fonte dos dados
[Portal de Dados Abertos do Governo de SP](https://dadosabertos.sp.gov.br/dataset/multas-pagas) — DETRAN-SP

## Arquitetura

CSVs mensais (DETRAN-SP)
→ Spark lê múltiplos arquivos de uma vez (wildcard)
→ Agregações e window functions
→ Resultados salvos em Parquet
→ Visualização com Pandas + Matplotlib

## Tecnologias
- Apache Spark (PySpark) 4.2.0
- Python 3.14, Pandas, Matplotlib
- Formato Parquet
- Java 25 (JDK) + winutils (ambiente Windows)

## Principais achados
- **855.524 registros** processados de 3 meses combinados
- São Paulo (capital) concentra **72%** de todas as multas do estado — mais de 40x o segundo colocado (Guarulhos)
- A infração mais comum, de longe, não é comportamento de risco: é **atraso na transferência de propriedade do veículo** (345 mil ocorrências, ~40% do total) — sugerindo que simplificar processos documentais pode ter mais impacto que campanhas educativas
- Apenas 3,26% das multas são de veículos com placa de fora de SP
- Crescimento constante mês a mês: 245k → 289k → 320k multas (nov/2025 → jan/2026)

## Visualizações

![Top municípios](graficos/top_municipios.png)
![Evolução mensal](graficos/evolucao_mensal.png)
![Distribuição por tipo de veículo](graficos/por_tipo_veiculo.png)
![Infrações perigosas por município](graficos/infracoes_perigosas.png)

## Como rodar

1. Baixe os CSVs mensais do [Portal de Dados Abertos SP](https://dadosabertos.sp.gov.br/dataset/multas-pagas) para `dados_brutos/`
2. Instale as dependências:
```bash
pip install pyspark pandas matplotlib pyarrow
```
3. Configure Java 17+ e `winutils.exe` (necessário para Spark no Windows)
4. Rode a análise:
```bash
python analise_multas.py
```
5. Gere os gráficos:
```bash
python gerar_graficos.py
```

## Aprendizados
- Processamento de múltiplos arquivos com Spark usando wildcard
- Window functions para ranking dentro de grupos (`Window.partitionBy`)
- Configuração de ambiente Spark no Windows (JDK, JAVA_HOME, winutils, HADOOP_HOME)
- Diferença prática entre Pandas (processamento em memória, single-node) e Spark (processamento distribuído, lazy evaluation)
- Limitações de dados públicos: categorias agregadas (ex: "Outras UFs") escondem granularidade