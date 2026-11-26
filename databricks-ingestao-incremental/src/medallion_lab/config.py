"""Explicit, immutable settings for the read-only incremental-ingestion lab."""
from dataclasses import dataclass


@dataclass(frozen=True)
class PreflightConfig:
    controle: str = "workspace.bronze.controle_ingestao_arquivos_lab"
    bronze: str = "workspace.bronze.vendas_incremental_lab"
    dry_run: bool = True


@dataclass(frozen=True)
class ReconcileConfig:
    bronze: str = "workspace.bronze.vendas_incremental_lab"
    silver: str = "workspace.silver.vendas_incremental_lab"
    auditoria: str = "workspace.silver.auditoria_qualidade"
    gold: str = "workspace.gold.fato_vendas_incremental_lab"
    produtos: str = "workspace.gold.dim_produtos_lab"
    dry_run: bool = True


@dataclass(frozen=True)
class LineageConfig:
    controle: str = "workspace.bronze.controle_ingestao_arquivos_lab"
    bronze: str = "workspace.bronze.vendas_incremental_lab"
    linhagem: str = "workspace.bronze.linhagem_ocorrencias_lab"
    fonte: str = "lab_medalhao_csv/vendas"
    dry_run: bool = True
