"""Caminho analítico: safra, roll rate e PD a partir do histórico no data lake.

A lógica é testável fora do Databricks (PySpark local); `analitico.jobs` tem os pontos de entrada
dos jobs e `analitico.orquestrar` roda na VM.
"""
