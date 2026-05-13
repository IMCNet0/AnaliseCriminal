"""Pipeline: ingere DadosProdutividade_XXXX.xlsx → parquet particionado.

Saída: data/processed/produtividade/<FONTE>/<ANO>.parquet
  FONTE = chave normalizada da aba (PRESOS, VEICULOS, ARMAS, DROGAS_GRAMAS,
          APREENSAO_ENTORPECENTE, FLAGRANTES, ECA, PRISOES)

Uso:
    python pipeline/ingest_produtividade.py
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW  = ROOT / "data" / "raw" / "ssp"
OUT  = ROOT / "data" / "processed" / "produtividade"

SP_ALIASES = {"S.PAULO", "S. PAULO", "SAO PAULO", "SÃO PAULO"}

# Mapeamento: prefixo normalizado do nome da aba → chave de FONTE
_ABA_MAP: list[tuple[str, str]] = [
    ("PRESOS",                "PRESOS"),
    ("N",                     "VEICULOS"),   # "N VEICULOS..." / "Nº VEÍCULOS..."
    ("ARMAS",                 "ARMAS"),
    ("ENTORPECENTES_GRAMAS",  "DROGAS_GRAMAS"),
    ("APREENSAO",             "APREENSAO_ENTORPECENTE"),
    ("FLAGRANTES",            "FLAGRANTES"),
    ("ART",                   "ECA"),
    ("PRISOES",               "PRISOES"),
    ("PRISÕES",               "PRISOES"),
    ("VEICULOS",              "VEICULOS"),   # 2026 usa "VEICULOS RECUPERADOS"
]

# Colunas que queremos manter (subset — economiza espaço)
_KEEP_COLS = [
    "ID_DELEGACIA", "NOME_DEPARTAMENTO", "NOME_SECCIONAL",
    "NOME_DELEGACIA", "NOME_MUNICIPIO",
    "ANO_BO", "NUM_BO",
    "DATA_OCORRENCIA_BO", "HORA_OCORRENCIA_BO", "DESCR_PERIODO",
    "FLAG_FLAGRANTE", "FLAG_STATUS",
    "DESCR_TIPOLOCAL", "BAIRRO", "LOGRADOURO", "LATITUDE", "LONGITUDE",
    "CONT_PESSOA", "DESCR_TIPO_PESSOA", "SEXO_PESSOA", "IDADE_PESSOA",
    "COR_CUTIS", "DESCR_PROFISSAO", "DESCR_GRAU_INSTRUCAO",
    "NATUREZA_APURADA", "MES_ESTATISTICA", "ANO_ESTATISTICA",
    # colunas específicas de algumas abas
    "DESCRICAO_APRESENTACAO",
    "NOME_DEPARTAMENTO_CIRC", "NOME_SECCIONAL_CIRC",
    "NOME_DELEGACIA_CIRC", "NOME_MUNICIPIO_CIRC",
]


def _normaliza_aba(nome: str) -> str | None:
    """Devolve a chave FONTE para um nome de aba, ou None se ignorar."""
    n = nome.strip().upper()
    # ignora abas de metadados
    if n.startswith("CAMPOS") or n.startswith("A PRESENT"):
        return None
    for prefixo, fonte in _ABA_MAP:
        if n.startswith(prefixo):
            return fonte
    return None


def _norm_municipio(s: str) -> str:
    import unicodedata
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().upper().strip()
    return s


def _ingest_xlsx(path: Path) -> dict[str, pd.DataFrame]:
    """Lê todas as abas relevantes de um xlsx e filtra SP-Capital."""
    xl = pd.ExcelFile(path)
    resultado: dict[str, pd.DataFrame] = {}

    for aba in xl.sheet_names:
        fonte = _normaliza_aba(aba)
        if fonte is None:
            continue

        df = pd.read_excel(path, sheet_name=aba, dtype=str)
        if df.empty:
            continue

        # Filtra SP-Capital via NOME_MUNICIPIO
        if "NOME_MUNICIPIO" in df.columns:
            nm = df["NOME_MUNICIPIO"].fillna("").apply(_norm_municipio)
            df = df[nm.isin(SP_ALIASES)].copy()
        if df.empty:
            continue

        # Mantém apenas colunas disponíveis
        keep = [c for c in _KEEP_COLS if c in df.columns]
        df = df[keep].copy()

        df["FONTE"] = fonte

        if fonte in resultado:
            resultado[fonte] = pd.concat([resultado[fonte], df], ignore_index=True)
        else:
            resultado[fonte] = df

    return resultado


def run() -> None:
    arquivos = sorted(RAW.glob("DadosProdutividade_*.xlsx"))
    if not arquivos:
        print("Nenhum DadosProdutividade_*.xlsx encontrado em", RAW)
        sys.exit(1)

    acumulado: dict[str, list[pd.DataFrame]] = {}
    for arq in arquivos:
        ano = re.search(r"(\d{4})", arq.name)
        print(f"Lendo {arq.name} …", flush=True)
        dfs = _ingest_xlsx(arq)
        for fonte, df in dfs.items():
            # Tenta extrair ANO do nome do arquivo como fallback
            if "ANO_ESTATISTICA" not in df.columns and ano:
                df["ANO_ESTATISTICA"] = ano.group(1)
            acumulado.setdefault(fonte, []).append(df)

    OUT.mkdir(parents=True, exist_ok=True)

    for fonte, lista in acumulado.items():
        df_all = pd.concat(lista, ignore_index=True)

        # Converte tipos básicos
        for col in ("ANO_ESTATISTICA", "MES_ESTATISTICA", "ANO_BO", "IDADE_PESSOA", "CONT_PESSOA"):
            if col in df_all.columns:
                df_all[col] = pd.to_numeric(df_all[col], errors="coerce")

        for col in ("DATA_OCORRENCIA_BO",):
            if col in df_all.columns:
                df_all[col] = pd.to_datetime(df_all[col], errors="coerce")

        out_path = OUT / f"{fonte}.parquet"
        df_all.to_parquet(out_path, index=False, engine="pyarrow")
        print(f"  -> {out_path.name}  {len(df_all):,} linhas  {out_path.stat().st_size//1024} KB")

    print("\nConcluído.")


if __name__ == "__main__":
    run()
