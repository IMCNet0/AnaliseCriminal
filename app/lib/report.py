"""Geração de relatório completo — local only.

Coleta todos os indicadores com os filtros ativos, monta figuras Plotly e
renderiza um HTML autocontido para download. Insights gerados via API
Anthropic (claude-sonnet-4-6) se ANTHROPIC_API_KEY estiver disponível;
caso contrário, texto analítico baseado em regras.
"""
from __future__ import annotations

import base64
import os
import re
from datetime import datetime
from typing import Optional

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import plotly.io as pio

from .filters import GlobalFilters
from . import data as _data
from . import stats as _stats


def _get_api_key(name: str) -> str:
    """Lê chave de API do st.secrets (local/Cloud) ou variável de ambiente.

    Prioridade: st.secrets > os.environ. Retorna string vazia se ausente.
    """
    try:
        import streamlit as st
        val = st.secrets.get(name, "")
        if val and val != "COLE_SUA_CHAVE_AQUI":
            return str(val)
    except Exception:
        pass
    return os.environ.get(name, "")


# ---------------------------------------------------------------------------
# Coleta de dados
# ---------------------------------------------------------------------------

def gather(f: GlobalFilters) -> dict:
    """Coleta todos os dados necessários para o relatório com os filtros de f."""
    serie = (
        _data.serie_contextual_conduta(f.dp_cod, f.condutas)
        if f.condutas else
        _data.serie_contextual(f.dp_cod)
    )
    if serie.empty:
        serie_f = pd.DataFrame()
    else:
        mask = f.mask_date(serie) & f.mask_natureza(serie)
        serie_f = serie.loc[mask].copy()

    total_periodo = int(serie_f["N"].sum()) if not serie_f.empty else 0
    ultimo_ano = int(serie_f["ANO"].max()) if not serie_f.empty else f.data_fim.year
    total_ultimo_ano = int(serie_f.loc[serie_f["ANO"] == ultimo_ano, "N"].sum()) if not serie_f.empty else 0
    anos_unicos = sorted(serie_f["ANO"].unique().tolist()) if not serie_f.empty else []

    # delta_yoy calculado após yoy_df (usa prev_year_window — mesmo período ano anterior)
    delta_yoy = 0.0
    total_periodo_anterior = 0

    # Ranking de naturezas
    if not serie_f.empty and "NATUREZA_APURADA" in serie_f.columns:
        nat_counts = (
            serie_f.groupby("NATUREZA_APURADA", observed=True)["N"]
            .sum().sort_values(ascending=False).reset_index()
        )
    else:
        nat_counts = pd.DataFrame(columns=["NATUREZA_APURADA", "N"])

    # Evolução mensal — top 5 naturezas
    top5 = nat_counts.head(5)["NATUREZA_APURADA"].tolist() if not nat_counts.empty else []
    if not serie_f.empty and "DATA" in serie_f.columns and top5:
        mensal = (
            serie_f[serie_f["NATUREZA_APURADA"].isin(top5)]
            .groupby(["DATA", "NATUREZA_APURADA"], observed=True)["N"]
            .sum().reset_index().sort_values("DATA")
        )
    else:
        mensal = pd.DataFrame()

    # Comparação YoY por natureza (top 10)
    d_prev_ini, d_prev_fim = f.prev_year_window()
    if not serie.empty and "DATA" in serie.columns:
        mask_curr = f.mask_date(serie) & f.mask_natureza(serie)
        mask_prev = (
            pd.to_datetime(serie["DATA"]).between(
                pd.Timestamp(d_prev_ini), pd.Timestamp(d_prev_fim)
            ) & f.mask_natureza(serie)
        )
        tot_curr = serie.loc[mask_curr].groupby("NATUREZA_APURADA", observed=True)["N"].sum()
        tot_prev = serie.loc[mask_prev].groupby("NATUREZA_APURADA", observed=True)["N"].sum()
        yoy_df = pd.DataFrame({"atual": tot_curr, "anterior": tot_prev}).fillna(0)
        yoy_df["variacao_pct"] = (
            (yoy_df["atual"] - yoy_df["anterior"])
            / yoy_df["anterior"].replace(0, pd.NA) * 100
        )
        yoy_df = yoy_df.reset_index().sort_values("atual", ascending=False).head(10)
        # delta_yoy correto: período atual vs mesmo período no ano anterior
        curr_sum = int(tot_curr.sum())
        prev_sum = int(tot_prev.sum())
        delta_yoy = (curr_sum - prev_sum) / prev_sum * 100 if prev_sum > 0 else 0.0
        total_periodo_anterior = prev_sum
    else:
        yoy_df = pd.DataFrame()

    # Ranking por DP
    dp_df = _data.por_dp()
    if not dp_df.empty:
        dp_mask = f.mask_date(dp_df) & f.mask_natureza(dp_df)
        dp_f = dp_df.loc[dp_mask].copy()
    else:
        dp_f = pd.DataFrame()

    if not dp_f.empty and "DpGeoDes" in dp_f.columns:
        grp_cols = (["DpGeoCod", "DpGeoDes"] if "DpGeoCod" in dp_f.columns
                    else ["DpGeoDes"])
        dp_rank = (
            dp_f.groupby(grp_cols, observed=True)["N"]
            .sum().sort_values(ascending=False).head(15).reset_index()
        )
    else:
        dp_rank = pd.DataFrame()

    # Pin selected DP at the top for immediate comparison
    if f.dp_cod and not dp_rank.empty and "DpGeoCod" in dp_rank.columns:
        _sel_key = str(f.dp_cod).strip()
        _r_nums = pd.to_numeric(dp_rank["DpGeoCod"], errors="coerce")
        _r_valid = _r_nums.dropna()
        if not _r_valid.empty and (_r_valid == _r_valid.astype("int64")).all():
            _r_norm = _r_nums.astype("Int64").astype("string")
        else:
            _r_norm = dp_rank["DpGeoCod"].astype("string").str.strip()
        _r_sel = _r_norm == _sel_key
        if _r_sel.any():
            dp_rank = pd.concat([dp_rank[_r_sel], dp_rank[~_r_sel]], ignore_index=True)
        elif not dp_f.empty and "DpGeoCod" in dp_f.columns:
            _f_nums = pd.to_numeric(dp_f["DpGeoCod"], errors="coerce")
            _f_valid = _f_nums.dropna()
            if not _f_valid.empty and (_f_valid == _f_valid.astype("int64")).all():
                _f_norm = _f_nums.astype("Int64").astype("string")
            else:
                _f_norm = dp_f["DpGeoCod"].astype("string").str.strip()
            _f_rows = dp_f.loc[_f_norm == _sel_key]
            if not _f_rows.empty:
                _grp2 = [c for c in ["DpGeoCod", "DpGeoDes"] if c in _f_rows.columns]
                _sel_total = _f_rows.groupby(_grp2, as_index=False, observed=True)["N"].sum()
                dp_rank = pd.concat([_sel_total, dp_rank.head(14)], ignore_index=True)

    # Breakdown por natureza das DPs do ranking (barras empilhadas no relatório)
    dp_rank_nat = pd.DataFrame()
    if (not dp_rank.empty and "DpGeoDes" in dp_rank.columns
            and not dp_f.empty and "DpGeoDes" in dp_f.columns
            and "NATUREZA_APURADA" in dp_f.columns):
        _top_des = dp_rank["DpGeoDes"].dropna().tolist()
        dp_rank_nat = (
            dp_f[dp_f["DpGeoDes"].isin(_top_des)]
            .groupby(["DpGeoDes", "NATUREZA_APURADA"], as_index=False, observed=True)["N"].sum()
        )

    # Todos os DPs (para o mapa coroplético — sem limite de top 15)
    if not dp_f.empty and "DpGeoCod" in dp_f.columns:
        dp_all = (
            dp_f.groupby("DpGeoCod", observed=True)["N"]
            .sum().reset_index()
        )
        dp_all["DpGeoCod"] = _data._norm_dp_cod(dp_all["DpGeoCod"])
    else:
        dp_all = pd.DataFrame()

    # Série mensal total (para STL simplificado)
    serie_total = pd.DataFrame()
    if not serie_f.empty and "DATA" in serie_f.columns:
        serie_total = (
            serie_f.groupby("DATA")["N"].sum().reset_index().sort_values("DATA")
        )

    # Matriz hora × dia
    mhd_raw = _data.matriz_hora_dia()
    if not mhd_raw.empty:
        mhd_mask = f.mask_date(mhd_raw) & f.mask_natureza(mhd_raw)
        if f.dp_cod:
            mhd_mask &= f.mask_dp(mhd_raw)
        mhd_f = mhd_raw.loc[mhd_mask].copy()
    else:
        mhd_f = pd.DataFrame()

    # Matriz dia do mês × faixa hora
    dm_raw = _data.dia_mes()
    if not dm_raw.empty:
        dm_mask = f.mask_date(dm_raw) & f.mask_natureza(dm_raw)
        if f.dp_cod:
            dm_mask &= f.mask_dp(dm_raw)
        dia_mes_f = dm_raw.loc[dm_mask].copy()
    else:
        dia_mes_f = pd.DataFrame()

    # Evolução anual (totais por ano)
    evol_anual = pd.DataFrame()
    if not serie_f.empty:
        evol_anual = (
            serie_f.groupby(["ANO", "NATUREZA_APURADA"], observed=True)["N"]
            .sum().reset_index()
        )

    # Quintiliano — Onde (subtraídos tipolocal/periodo)
    _df_tlp = _data.subtraidos_tipolocal_periodo()
    if not _df_tlp.empty:
        _tlp_mask = f.mask_date(_df_tlp)
        if f.dp_cod and "DpGeoCod" in _df_tlp.columns:
            _tlp_mask &= f.mask_dp(_df_tlp)
        tlp_f = _df_tlp.loc[_tlp_mask].copy()
        _vp_agg = tlp_f.groupby("DESCR_TIPOLOCAL", as_index=False, observed=True)["N"].sum() if not tlp_f.empty and "DESCR_TIPOLOCAL" in tlp_f.columns else pd.DataFrame()
        if not _vp_agg.empty:
            _vp_row = _vp_agg[_vp_agg["DESCR_TIPOLOCAL"].str.strip().str.lower() == "via pública"]
            n_via_publica = int(_vp_row["N"].sum())
            total_subtraidos = int(_vp_agg["N"].sum())
        else:
            n_via_publica = 0
            total_subtraidos = 0
    else:
        tlp_f = pd.DataFrame()
        n_via_publica = 0
        total_subtraidos = 0

    # Quintiliano — Como (conduta criminal)
    _df_cond = _data.serie_conduta()
    if not _df_cond.empty:
        _cond_mask = f.mask_date(_df_cond) & f.mask_natureza(_df_cond)
        cond_f = _df_cond.loc[_cond_mask].copy()
    else:
        cond_f = pd.DataFrame()

    # Logradouro ranking — omitido quando DP selecionada (fonte não tem DpGeoCod)
    if not f.dp_cod:
        _df_log_r = _data.logradouro_ranking()
        if not _df_log_r.empty:
            _log_mask = f.mask_date(_df_log_r)
            log_f = _df_log_r.loc[_log_mask].copy()
        else:
            log_f = pd.DataFrame()
    else:
        log_f = pd.DataFrame()

    # Centro/zoom do mapa para o DP selecionado (fallback: SP-Capital)
    dp_map_center = _dp_map_center(f.dp_cod)

    # Pontos para mapas scatter/heatmap
    pontos_f = _gather_pontos(f)

    # ── Novos campos para gráficos de séries temporais e YoY ─────────────────

    # Top 5 naturezas por volume no período filtrado
    top5_nats: list[str] = nat_counts.head(5)["NATUREZA_APURADA"].tolist() if not nat_counts.empty else []

    # Série filtrada apenas por natureza (sem corte de data) — para STL e YoY
    serie_full_nat: pd.DataFrame = (
        serie.loc[f.mask_natureza(serie)].copy() if not serie.empty else pd.DataFrame()
    )

    # Série histórica completa para STL: filtra por natureza, sem data_ini, até data_fim
    _stl_raw = serie_full_nat.copy() if not serie_full_nat.empty else pd.DataFrame()
    if not _stl_raw.empty and "DATA" in _stl_raw.columns:
        _stl_raw = _stl_raw[_stl_raw["DATA"] <= pd.Timestamp(f.data_fim)]
        if top5_nats:
            _stl_raw = _stl_raw[_stl_raw["NATUREZA_APURADA"].isin(top5_nats)]
        stl_ts: pd.Series = (
            _stl_raw.groupby("DATA")["N"].sum().sort_index().rename("ocorrencias")
        )
    else:
        stl_ts = pd.Series(dtype="float64")

    # mensal_top5: mensal com agrupamento por década se dia_mes disponível
    mensal_top5: pd.DataFrame
    if not serie_f.empty and top5_nats and not dia_mes_f.empty:
        _dm_top = dia_mes_f[dia_mes_f["NATUREZA_APURADA"].isin(top5_nats)].copy() if "NATUREZA_APURADA" in dia_mes_f.columns else pd.DataFrame()
        if not _dm_top.empty and {"DIA_MES", "ANO", "MES"}.issubset(_dm_top.columns):
            _dm_top["_dec"] = _dm_top["DIA_MES"].apply(
                lambda _d: 1 if _d <= 10 else (11 if _d <= 20 else 21)
            )
            _dm_top["DATA"] = pd.to_datetime(
                _dm_top["ANO"].astype(str) + "-"
                + _dm_top["MES"].astype(str).str.zfill(2) + "-"
                + _dm_top["_dec"].astype(str).str.zfill(2),
                errors="coerce",
            )
            mensal_top5 = (
                _dm_top.groupby(["DATA", "NATUREZA_APURADA"], observed=True)["N"]
                .sum().reset_index().sort_values("DATA")
            )
        else:
            mensal_top5 = mensal.copy() if not mensal.empty else pd.DataFrame()
    elif not mensal.empty:
        mensal_top5 = mensal.copy()
    else:
        mensal_top5 = pd.DataFrame()

    # Força ordem categórica no mensal_top5 igual ao rank
    if not mensal_top5.empty and "NATUREZA_APURADA" in mensal_top5.columns and top5_nats:
        mensal_top5["NATUREZA_APURADA"] = pd.Categorical(
            mensal_top5["NATUREZA_APURADA"], categories=top5_nats, ordered=True,
        )

    return {
        "filtros": f,
        "serie_f": serie_f,
        "serie_total": serie_total,
        "total_periodo": total_periodo,
        "total_periodo_anterior": total_periodo_anterior,
        "total_ultimo_ano": total_ultimo_ano,
        "ultimo_ano": ultimo_ano,
        "delta_yoy": delta_yoy,
        "anos_unicos": anos_unicos,
        "nat_counts": nat_counts,
        "mensal": mensal,
        "mensal_top5": mensal_top5,
        "top5_nats": top5_nats,
        "stl_ts": stl_ts,
        "serie_full_nat": serie_full_nat,
        "yoy_df": yoy_df,
        "dp_rank": dp_rank,
        "dp_all": dp_all,
        "pontos_f": pontos_f,
        "dp_map_center": dp_map_center,
        "mhd_f": mhd_f,
        "dia_mes_f": dia_mes_f,
        "evol_anual": evol_anual,
        "d_prev_ini": d_prev_ini,
        "d_prev_fim": d_prev_fim,
        "tlp_f": tlp_f,
        "cond_f": cond_f,
        "log_f": log_f,
        "n_via_publica": n_via_publica,
        "total_subtraidos": total_subtraidos,
        "dp_rank_nat": dp_rank_nat,
    }


_PROCESSED_PATH = (
    __import__("pathlib").Path(__file__).resolve().parents[2]
    / "data" / "processed" / "sp_dados_criminais"
)

# Colunas lidas do parquet — evita carregar lat/lon/texto livre desnecessários
_QUIZ_COLS = [
    "NOME_MUNICIPIO", "NATUREZA_APURADA", "ANO_ESTATISTICA", "MES_ESTATISTICA",
    "NOME_DELEGACIA", "NOME_SECCIONAL", "BAIRRO",
    "DESCR_TIPOLOCAL", "DESC_PERIODO", "DESCR_CONDUTA",
]


def _load_processed_sp() -> pd.DataFrame:
    """Lê todos os parquets de data/processed filtrados para SP-Capital.

    Usa pyarrow.dataset para varredura lazy (sem carregar tudo em RAM de uma vez).
    Retorna DataFrame vazio se o diretório não existir (ambiente Cloud sem full data).
    """
    if not _PROCESSED_PATH.exists():
        return pd.DataFrame()

    import pyarrow.dataset as ds  # type: ignore

    cols_existentes = None
    try:
        dataset = ds.dataset(str(_PROCESSED_PATH), format="parquet", partitioning="hive")
        # Lê apenas as colunas necessárias; ignora colunas ausentes em parquets antigos
        schema_cols = [c for c in _QUIZ_COLS if c in dataset.schema.names]
        tbl = dataset.to_table(columns=schema_cols)
        df = tbl.to_pandas()
    except Exception:
        return pd.DataFrame()

    if df.empty:
        return df

    # Filtra SP-Capital
    if "NOME_MUNICIPIO" in df.columns:
        nm = df["NOME_MUNICIPIO"].astype("string").str.strip().str.upper()
        aliases = {"SAO PAULO", "S.PAULO", "S. PAULO"}
        df = df[nm.isin(aliases)].copy()

    return df


def _load_celulares_stats() -> dict:
    """Carrega e resume o agregado de celulares subtraídos para o quiz.

    Usa data/aggregates/por_celulares.parquet (o mesmo que a aba Subtraídos).
    Retorna dict vazio se o arquivo não existir.
    """
    import pyarrow.parquet as pq  # type: ignore

    cel_path = _data.AGG / "por_celulares.parquet"
    if not cel_path.exists():
        return {}

    try:
        tbl = pq.read_table(str(cel_path), columns=["ANO", "MES", "RUBRICA", "MARCA_OBJETO", "N"])
        df = tbl.to_pandas()
    except Exception:
        return {}

    if df.empty:
        return {}

    rub = df["RUBRICA"].astype("string").str.upper().str.strip()
    df_furto = df[rub.str.startswith("FURTO")]
    df_roubo = df[rub.str.startswith("ROUBO")]

    por_ano_furto = df_furto.groupby("ANO")["N"].sum().sort_index()
    por_ano_roubo = df_roubo.groupby("ANO")["N"].sum().sort_index()

    # Último mês disponível por ano (detecta ano parcial)
    ultimo_mes: dict[int, int] = {}
    if "MES" in df.columns:
        for ano in df["ANO"].dropna().unique():
            m = df.loc[df["ANO"] == ano, "MES"].dropna()
            if not m.empty:
                ultimo_mes[int(ano)] = int(m.max())

    # Top marcas (normaliza case)
    df_fr = pd.concat([df_furto, df_roubo])
    top_marcas = (
        df_fr.groupby(df_fr["MARCA_OBJETO"].str.strip().str.title())["N"]
        .sum().sort_values(ascending=False).head(10)
    )

    return {
        "por_ano_furto":  por_ano_furto.to_dict(),
        "por_ano_roubo":  por_ano_roubo.to_dict(),
        "ultimo_mes":     ultimo_mes,
        "top_marcas":     top_marcas.to_dict(),
        "anos":           sorted(df["ANO"].dropna().unique().astype(int).tolist()),
    }


def gather_full() -> dict:
    """Lê TODOS os registros de data/processed e monta contexto rico para o Quiz.

    Lê os parquets brutos (particionados por ANO/MES), filtra SP-Capital e
    computa estatísticas detalhadas: por natureza, por ano, YoY, top delegacias,
    top bairros, tipo de local, período do dia.

    Se data/processed não existir (ambiente Cloud), usa os agregados como fallback.
    """
    df = _load_processed_sp()

    # ── fallback: usa agregados quando o processado completo não está disponível ──
    if df.empty:
        serie = _data.serie_contextual(None)
        if serie.empty:
            return {
                "filtros": None,
                "escopo_label": "SP-Capital (base completa)",
                "periodo_label": "N/D",
                "anos_unicos": [],
                "serie_f": pd.DataFrame(),
                "serie_total": pd.DataFrame(),
                "total_periodo": 0,
                "total_periodo_anterior": 0,
                "ultimo_ano": 0,
                "delta_yoy": 0.0,
                "nat_counts": pd.DataFrame(columns=["NATUREZA_APURADA", "N"]),
                "yoy_df": pd.DataFrame(),
                "dp_rank": pd.DataFrame(),
                "dp_all": pd.DataFrame(),
                "pontos_f": pd.DataFrame(),
                "dp_map_center": {"lat": -23.5505, "lon": -46.6333, "zoom": 10},
                "mhd_f": pd.DataFrame(),
                "dia_mes_f": pd.DataFrame(),
                "evol_anual": pd.DataFrame(),
                "d_prev_ini": None,
                "d_prev_fim": None,
                "extra": {},
            }
        # Fallback: agrega da série pré-computada
        df_agg = serie.rename(columns={"ANO": "ANO_ESTATISTICA", "MES": "MES_ESTATISTICA"})
        total = int(df_agg["N"].sum()) if "N" in df_agg else 0
        anos_unicos = sorted(df_agg["ANO_ESTATISTICA"].dropna().unique().tolist())
        nat_counts = (
            df_agg.groupby("NATUREZA_APURADA", observed=True)["N"]
            .sum().sort_values(ascending=False).reset_index()
        )
        evol_anual_fb = (
            df_agg.groupby(["ANO_ESTATISTICA", "NATUREZA_APURADA"], observed=True)["N"]
            .sum().reset_index()
        )
        # YoY via agregados
        yoy_df = pd.DataFrame()
        if len(anos_unicos) >= 2:
            a_atual, a_prev = anos_unicos[-1], anos_unicos[-2]
            curr_nat = (df_agg[df_agg["ANO_ESTATISTICA"] == a_atual]
                        .groupby("NATUREZA_APURADA", observed=True)["N"].sum())
            prev_nat = (df_agg[df_agg["ANO_ESTATISTICA"] == a_prev]
                        .groupby("NATUREZA_APURADA", observed=True)["N"].sum())
            yoy_df = pd.DataFrame({"atual": curr_nat, "anterior": prev_nat}).fillna(0)
            yoy_df["variacao_pct"] = (
                (yoy_df["atual"] - yoy_df["anterior"])
                / yoy_df["anterior"].replace(0, pd.NA) * 100
            )
            yoy_df = yoy_df.reset_index().sort_values("atual", ascending=False).head(15)
        extra: dict = {"evol_anual": evol_anual_fb}
    else:
        # Cada linha é um registro (BO) — conta diretamente
        total = len(df)
        anos_unicos = sorted(df["ANO_ESTATISTICA"].dropna().unique().astype(int).tolist())

        nat_counts = df["NATUREZA_APURADA"].value_counts().reset_index()
        nat_counts.columns = ["NATUREZA_APURADA", "N"]

        top_bairros = pd.DataFrame()
        if "BAIRRO" in df.columns:
            top_bairros = (
                df["BAIRRO"].dropna().str.strip().str.upper()
                .value_counts().head(15).reset_index()
            )
            top_bairros.columns = ["BAIRRO", "N"]

        top_dp = pd.DataFrame()
        if "NOME_DELEGACIA" in df.columns:
            top_dp = (
                df["NOME_DELEGACIA"].dropna().str.strip()
                .value_counts().head(15).reset_index()
            )
            top_dp.columns = ["DpGeoDes", "N"]  # normaliza para o mesmo nome usado por gather()

        top_local = pd.DataFrame()
        if "DESCR_TIPOLOCAL" in df.columns:
            top_local = (
                df["DESCR_TIPOLOCAL"].dropna().str.strip()
                .value_counts().head(10).reset_index()
            )
            top_local.columns = ["TIPO_LOCAL", "N"]

        top_periodo = pd.DataFrame()
        if "DESC_PERIODO" in df.columns:
            top_periodo = (
                df["DESC_PERIODO"].dropna().str.strip()
                .value_counts().reset_index()
            )
            top_periodo.columns = ["PERIODO", "N"]

        evol_anual_raw = (
            df.groupby(["ANO_ESTATISTICA", "NATUREZA_APURADA"], observed=True)
            .size().reset_index(name="N")
        )
        por_ano = df.groupby("ANO_ESTATISTICA").size().reset_index(name="N")

        # Último mês disponível por ano (informa ao quiz que 2026 é parcial)
        ultimo_mes_por_ano: dict = {}
        if "MES_ESTATISTICA" in df.columns:
            for ano in anos_unicos:
                meses = df.loc[df["ANO_ESTATISTICA"] == ano, "MES_ESTATISTICA"].dropna()
                if not meses.empty:
                    ultimo_mes_por_ano[int(ano)] = int(meses.max())

        # Tabela ano × natureza — inclui TODAS as naturezas por ano (não só top)
        nat_por_ano = (
            df.groupby(["ANO_ESTATISTICA", "NATUREZA_APURADA"], observed=True)
            .size().reset_index(name="N")
            .sort_values(["ANO_ESTATISTICA", "N"], ascending=[True, False])
        )

        # YoY: último ano vs penúltimo
        yoy_df = pd.DataFrame()
        if len(anos_unicos) >= 2:
            a_atual, a_prev = anos_unicos[-1], anos_unicos[-2]
            curr_nat = df[df["ANO_ESTATISTICA"] == a_atual].groupby("NATUREZA_APURADA").size()
            prev_nat = df[df["ANO_ESTATISTICA"] == a_prev].groupby("NATUREZA_APURADA").size()
            yoy_df = pd.DataFrame({"atual": curr_nat, "anterior": prev_nat}).fillna(0)
            yoy_df["variacao_pct"] = (
                (yoy_df["atual"] - yoy_df["anterior"])
                / yoy_df["anterior"].replace(0, pd.NA) * 100
            )
            yoy_df = yoy_df.reset_index().sort_values("atual", ascending=False).head(15)

        extra = {
            "evol_anual":        evol_anual_raw,
            "nat_por_ano":       nat_por_ano,
            "ultimo_mes_por_ano": ultimo_mes_por_ano,
            "top_bairros":       top_bairros,
            "top_dp_raw":        top_dp,
            "top_local":         top_local,
            "top_periodo":       top_periodo,
            "por_ano":           por_ano,
        }

    # Estatísticas de celulares subtraídos (via aggregate, disponível mesmo sem processed/)
    cel_stats = _load_celulares_stats()
    extra["cel_stats"] = cel_stats

    # dp_rank a partir dos dados brutos ou fallback via agregados
    dp_rank = extra.get("top_dp_raw", pd.DataFrame())
    if dp_rank.empty:
        dp_df = _data.por_dp()
        if not dp_df.empty and "DpGeoDes" in dp_df.columns:
            grp_cols = (["DpGeoCod", "DpGeoDes"] if "DpGeoCod" in dp_df.columns
                        else ["DpGeoDes"])
            dp_rank = (
                dp_df.groupby(grp_cols, observed=True)["N"]
                .sum().sort_values(ascending=False).head(15).reset_index()
            )

    # Período dos dados
    if anos_unicos:
        data_ini_lbl = f"01/01/{anos_unicos[0]}"
        data_fim_lbl = f"12/{anos_unicos[-1]}"
    else:
        data_ini_lbl = data_fim_lbl = "N/D"

    mhd_raw = _data.matriz_hora_dia()

    return {
        "filtros":               None,
        "escopo_label":          "SP-Capital (base completa)",
        "periodo_label":         f"{data_ini_lbl} a {data_fim_lbl}",
        "anos_unicos":           anos_unicos,
        "serie_f":               pd.DataFrame(),
        "serie_total":           pd.DataFrame(),
        "total_periodo":         total,
        "total_periodo_anterior": 0,
        "ultimo_ano":            int(anos_unicos[-1]) if anos_unicos else 0,
        "delta_yoy":             0.0,
        "nat_counts":            nat_counts,
        "yoy_df":                yoy_df,
        "dp_rank":               dp_rank,
        "dp_all":                pd.DataFrame(),
        "pontos_f":              pd.DataFrame(),
        "dp_map_center":         {"lat": -23.5505, "lon": -46.6333, "zoom": 10},
        "mhd_f":                 mhd_raw if not mhd_raw.empty else pd.DataFrame(),
        "dia_mes_f":             pd.DataFrame(),
        "evol_anual":            extra.get("evol_anual", pd.DataFrame()),
        "d_prev_ini":            None,
        "d_prev_fim":            None,
        "extra":                 extra,
    }


# ---------------------------------------------------------------------------
# Figuras
# ---------------------------------------------------------------------------

_GEO_PATH = (
    __import__("pathlib").Path(__file__).resolve().parents[2]
    / "data" / "geo" / "DP.json"
)

_LOGO_PATH = (
    __import__("pathlib").Path(__file__).resolve().parents[2]
    / "brand" / "InsideGeoLab_logo.PNG"
)

def _logo_b64() -> str:
    if _LOGO_PATH.exists():
        return base64.b64encode(_LOGO_PATH.read_bytes()).decode()
    return ""


def _dp_map_center(dp_cod: Optional[str]) -> tuple:
    """Retorna (lat, lon, zoom) para o DP selecionado.

    Lê DP.json, extrai o polígono da DP e calcula centróide + zoom a partir
    do bounding box. Fallback: SP-Capital centro/zoom padrão.
    """
    if not dp_cod or not _GEO_PATH.exists():
        return (-23.5505, -46.6333, 11)

    import json
    with open(_GEO_PATH, encoding="utf-8") as fh:
        geojson = json.load(fh)

    target = None
    for feat in geojson.get("features", []):
        raw = feat.get("properties", {}).get("DpGeoCod", "")
        try:
            norm = str(int(float(raw)))
        except (ValueError, TypeError):
            norm = str(raw).strip()
        if norm == str(dp_cod).strip():
            target = feat
            break

    if target is None:
        return (-23.5505, -46.6333, 11)

    coords_list: list = []

    def _extract(coords):
        if not coords:
            return
        if isinstance(coords[0], (int, float)):
            coords_list.append(coords)
        else:
            for c in coords:
                _extract(c)

    geom = target.get("geometry", {})
    geom_type = geom.get("type", "")
    if geom_type == "Polygon":
        for ring in geom.get("coordinates", []):
            _extract(ring)
    elif geom_type == "MultiPolygon":
        for poly in geom.get("coordinates", []):
            for ring in poly:
                _extract(ring)

    if not coords_list:
        return (-23.5505, -46.6333, 11)

    lons = [c[0] for c in coords_list]
    lats = [c[1] for c in coords_list]
    lat_c = (min(lats) + max(lats)) / 2
    lon_c = (min(lons) + max(lons)) / 2
    span = max(max(lats) - min(lats), max(lons) - min(lons))
    if span < 0.03:
        zoom = 14
    elif span < 0.07:
        zoom = 13
    elif span < 0.15:
        zoom = 12
    else:
        zoom = 11
    return (lat_c, lon_c, zoom)


def _dp_outline_trace(dp_cod: Optional[str]) -> Optional[go.Scattermapbox]:
    """Trace Scattermapbox com o contorno do polígono da DP selecionada.

    Retorna None se dp_cod não for fornecido, o arquivo DP.json não existir ou
    a DP não for encontrada no GeoJSON.
    """
    if not dp_cod or not _GEO_PATH.exists():
        return None

    import json
    with open(_GEO_PATH, encoding="utf-8") as fh:
        geojson = json.load(fh)

    target = None
    for feat in geojson.get("features", []):
        raw = feat.get("properties", {}).get("DpGeoCod", "")
        try:
            norm = str(int(float(raw)))
        except (ValueError, TypeError):
            norm = str(raw).strip()
        if norm == str(dp_cod).strip():
            target = feat
            break

    if target is None:
        return None

    geom = target.get("geometry", {})
    geom_type = geom.get("type", "")
    rings: list = []
    if geom_type == "Polygon":
        rings = geom.get("coordinates", [])
    elif geom_type == "MultiPolygon":
        for poly in geom.get("coordinates", []):
            rings.extend(poly)

    lats: list = []
    lons: list = []
    for ring in rings:
        for coord in ring:
            lons.append(coord[0])
            lats.append(coord[1])
        # None separa anéis (traço descontínuo entre polígonos)
        lats.append(None)
        lons.append(None)

    if not lats:
        return None

    dp_name = target.get("properties", {}).get("DpGeoDes", f"DP {dp_cod}")
    return go.Scattermapbox(
        lat=lats,
        lon=lons,
        mode="lines",
        line=dict(width=2.5, color="#1565C0"),
        name=f"Recorte: {dp_name}",
        hoverinfo="name",
        showlegend=True,
    )


def _gather_pontos(f: "GlobalFilters", max_total: int = 12_000) -> pd.DataFrame:
    """Coleta pontos de ocorrência para o período e filtros de f.

    Itera partições ano/mês, aplica filtros de natureza e DP em Python,
    e limita ao total de max_total pontos (amostragem reproducível).
    """
    ini = f.data_ini
    fim = f.data_fim

    year_months: list = []
    y, m = ini.year, ini.month
    while (y, m) <= (fim.year, fim.month):
        year_months.append((y, m))
        m += 1
        if m > 12:
            m, y = 1, y + 1

    frames = []
    per_month = max(500, max_total // max(len(year_months), 1))
    for ano, mes in year_months:
        try:
            df_pt = _data.pontos(ano, mes, natureza=None, dp_cod=f.dp_cod,
                                 max_rows=per_month)
            if not df_pt.empty:
                frames.append(df_pt)
        except Exception:
            pass

    if not frames:
        return pd.DataFrame()

    combined = pd.concat(frames, ignore_index=True)
    if f.naturezas and "NATUREZA_APURADA" in combined.columns:
        combined = combined[combined["NATUREZA_APURADA"].isin(f.naturezas)].copy()
    if len(combined) > max_total:
        combined = combined.sample(max_total, random_state=42)
    return combined


def _build_choro_figure(d: dict) -> Optional[go.Figure]:
    """Mapa coroplético de ocorrências por DP usando DP.json + open-street-map."""
    import json

    dp_all: pd.DataFrame = d.get("dp_all", pd.DataFrame())
    if dp_all.empty or not _GEO_PATH.exists():
        return None

    with open(_GEO_PATH, encoding="utf-8") as fh:
        geojson = json.load(fh)

    # Normaliza DpGeoCod no GeoJSON para inteiro-como-string ("10102")
    for feat in geojson.get("features", []):
        raw = feat.get("properties", {}).get("DpGeoCod", "")
        try:
            feat["properties"]["DpGeoCod"] = str(int(float(raw)))
        except (ValueError, TypeError):
            feat["properties"]["DpGeoCod"] = str(raw).strip()

    center_lat, center_lon, zoom = d.get("dp_map_center", (-23.5505, -46.6333, 11))
    # Quando um DP está selecionado, dá zoom adicional para centralizar o polígono
    _filtros_choro = d.get("filtros")
    if _filtros_choro and getattr(_filtros_choro, "dp_cod", None):
        zoom = min(zoom + 1, 15)
    fig = px.choropleth_mapbox(
        dp_all,
        geojson=geojson,
        locations="DpGeoCod",
        color="N",
        featureidkey="properties.DpGeoCod",
        mapbox_style="open-street-map",
        zoom=zoom,
        center={"lat": center_lat, "lon": center_lon},
        color_continuous_scale="YlOrRd",
        opacity=0.7,
        title="Distribuição Geográfica de Ocorrências por Delegacia (DP)",
        labels={"N": "Ocorrências", "DpGeoCod": "Cód. DP"},
    )
    fig.update_layout(
        margin=dict(l=0, r=0, t=50, b=0), height=520,
        legend=dict(orientation="h", yanchor="bottom", y=0.01,
                    xanchor="left", x=0.01,
                    bgcolor="rgba(255,255,255,0.85)", bordercolor="#cccccc", borderwidth=1),
    )
    _filtros_ch = d.get("filtros")
    if _filtros_ch and getattr(_filtros_ch, "dp_cod", None):
        _outline_ch = _dp_outline_trace(_filtros_ch.dp_cod)
        if _outline_ch:
            fig.add_trace(_outline_ch)
    return fig


def _build_pontos_figure(d: dict) -> Optional[go.Figure]:
    """Mapa de pontos dispersos de ocorrência."""
    pts: pd.DataFrame = d.get("pontos_f", pd.DataFrame())
    if pts.empty or not {"LATITUDE", "LONGITUDE"}.issubset(pts.columns):
        return None

    center_lat, center_lon, zoom = d.get("dp_map_center", (-23.5505, -46.6333, 11))
    _filtros_ptos = d.get("filtros")
    if _filtros_ptos and getattr(_filtros_ptos, "dp_cod", None):
        zoom = min(zoom + 1, 15)
    color_col = "NATUREZA_APURADA" if "NATUREZA_APURADA" in pts.columns else None
    hover: dict = {}
    if "NATUREZA_APURADA" in pts.columns:
        hover["NATUREZA_APURADA"] = True
    if "DATA_OCORRENCIA_BO" in pts.columns:
        hover["DATA_OCORRENCIA_BO"] = True

    total_str = f"{len(pts):,}".replace(",", ".")
    fig = px.scatter_mapbox(
        pts,
        lat="LATITUDE", lon="LONGITUDE",
        color=color_col,
        hover_data=hover or None,
        mapbox_style="open-street-map",
        zoom=zoom,
        center={"lat": center_lat, "lon": center_lon},
        opacity=0.55,
        title=f"Pontos de Ocorrência ({total_str} registros)",
        labels={"NATUREZA_APURADA": "Natureza"},
        color_discrete_sequence=px.colors.qualitative.Set2,
    )
    fig.update_traces(marker_size=5)
    fig.update_layout(
        margin=dict(l=0, r=0, t=50, b=0),
        height=520,
        legend=dict(orientation="h", yanchor="bottom", y=0.01,
                    xanchor="left", x=0.01,
                    bgcolor="rgba(255,255,255,0.85)", bordercolor="#cccccc", borderwidth=1),
    )
    _filtros_pt = d.get("filtros")
    if _filtros_pt and getattr(_filtros_pt, "dp_cod", None):
        _outline_pt = _dp_outline_trace(_filtros_pt.dp_cod)
        if _outline_pt:
            fig.add_trace(_outline_pt)
    return fig


def _build_calor_figure(d: dict, radius: int = 12, opacity: float = 0.75) -> Optional[go.Figure]:
    """Mapa de calor (densidade) de ocorrências."""
    pts: pd.DataFrame = d.get("pontos_f", pd.DataFrame())
    if pts.empty or not {"LATITUDE", "LONGITUDE"}.issubset(pts.columns):
        return None

    center_lat, center_lon, zoom = d.get("dp_map_center", (-23.5505, -46.6333, 11))
    # Zoom +1 para relatórios de DP específica — centraliza melhor na área do recorte
    filtros = d.get("filtros")
    if filtros and getattr(filtros, "dp_cod", None):
        zoom = min(zoom + 1, 15)
    total_str = f"{len(pts):,}".replace(",", ".")
    fig = px.density_mapbox(
        pts,
        lat="LATITUDE", lon="LONGITUDE",
        radius=radius,
        mapbox_style="open-street-map",
        zoom=zoom,
        center={"lat": center_lat, "lon": center_lon},
        color_continuous_scale="YlOrRd",
        opacity=opacity,
        title=f"Mapa de Calor — Densidade de Ocorrências ({total_str} registros)",
    )
    fig.update_layout(
        margin=dict(l=0, r=0, t=50, b=0), height=440,
        legend=dict(orientation="h", yanchor="bottom", y=0.01,
                    xanchor="left", x=0.01,
                    bgcolor="rgba(255,255,255,0.85)", bordercolor="#cccccc", borderwidth=1),
    )
    _filtros_ca = d.get("filtros")
    if _filtros_ca and getattr(_filtros_ca, "dp_cod", None):
        _outline_ca = _dp_outline_trace(_filtros_ca.dp_cod)
        if _outline_ca:
            fig.add_trace(_outline_ca)
    return fig


def build_figures(d: dict, calor_radius: int = 12, calor_opacity: float = 0.75) -> dict:
    """Constrói todas as figuras Plotly para o relatório."""
    import numpy as _np
    figs: dict[str, go.Figure] = {}
    _PALETTE = px.colors.qualitative.Set2

    # 1) Evolução mensal — barra empilhada por natureza (igual à aba Gráficos)
    if not d["mensal"].empty:
        _mensal = d["mensal"].copy()
        _serie_mes = (
            _mensal.groupby(["DATA", "NATUREZA_APURADA"], as_index=False, observed=True)["N"]
            .sum().sort_values(["DATA", "NATUREZA_APURADA"])
        )
        # Converte Categorical → str para evitar serialização bdata no Plotly 6.x
        _serie_mes["NATUREZA_APURADA"] = _serie_mes["NATUREZA_APURADA"].astype(str)
        fig_ov = px.bar(
            _serie_mes, x="DATA", y="N",
            color="NATUREZA_APURADA",
            barmode="stack",
            color_discrete_sequence=_PALETTE,
            labels={"N": "Ocorrências", "DATA": "Mês", "NATUREZA_APURADA": "Indicador criminal"},
        )
        fig_ov.update_layout(
            height=440,
            margin=dict(l=10, r=10, t=10, b=100),
            xaxis_title=None, yaxis_title="Ocorrências",
            legend=dict(orientation="h", y=-0.18, x=0),
        )
        figs["serie_overview"] = fig_ov

    # 2) Top 20 naturezas — barras empilhadas por ano (igual à aba Gráficos)
    if not d["nat_counts"].empty and not d["serie_f"].empty:
        _top_totais = d["nat_counts"].head(20).copy()
        _top_ano = (
            d["serie_f"][d["serie_f"]["NATUREZA_APURADA"].isin(_top_totais["NATUREZA_APURADA"])]
            .groupby(["NATUREZA_APURADA", "ANO"], as_index=False, observed=True)["N"].sum()
        )
        # _order_nat: ascendente (menor primeiro) — Plotly renderiza de baixo pra cima,
        # então o maior (último na lista) fica no topo. autorange="reversed" NÃO usado
        # para evitar conflito com categoryorder no HTML estático.
        _order_nat = _top_totais["NATUREZA_APURADA"][::-1].tolist()
        # Converte Categorical → str para evitar serialização bdata no Plotly 6.x
        _top_ano["NATUREZA_APURADA"] = _top_ano["NATUREZA_APURADA"].astype(str)
        _top_ano["ANO"] = _top_ano["ANO"].astype("Int64").astype("string")
        _anos_ord = sorted(_top_ano["ANO"].dropna().unique().tolist())
        if len(_anos_ord) >= 2:
            _stops = [i / (len(_anos_ord) - 1) for i in range(len(_anos_ord))]
            _paleta_ano = px.colors.sample_colorscale("Viridis", _stops)
        else:
            _paleta_ano = ["#440154"]
        _color_map_ano = dict(zip(_anos_ord, _paleta_ano))
        _top_ano = _top_ano.sort_values(["NATUREZA_APURADA", "ANO"])
        fig = px.bar(
            _top_ano, x="N", y="NATUREZA_APURADA",
            color="ANO",
            color_discrete_map=_color_map_ano,
            orientation="h",
            barmode="stack",
            labels={"N": "Ocorrências", "NATUREZA_APURADA": "Indicador", "ANO": "Ano"},
        )
        # category_orders em px.bar não gera categoryarray no Plotly 6.x —
        # usar update_layout.yaxis.categoryarray diretamente.
        fig.update_layout(
            height=max(400, 28 * len(_order_nat) + 120),
            margin=dict(l=260, r=10, t=10, b=90),
            xaxis_title="Ocorrências", yaxis_title=None,
            yaxis=dict(categoryorder="array", categoryarray=_order_nat),
            legend=dict(
                orientation="h", y=-0.12, x=0,
                title=dict(text="<b>Ano (período)</b>"),
                itemsizing="constant", traceorder="normal",
            ),
        )
        figs["top_naturezas"] = fig

    # 3) Comparação YoY — barras agrupadas (ordem: maior atual no topo)
    if not d["yoy_df"].empty:
        _yoy = d["yoy_df"].sort_values("atual", ascending=True)  # ascendente → maior no topo
        fig = go.Figure()
        fig.add_trace(go.Bar(
            name="Período atual",
            y=_yoy["NATUREZA_APURADA"].astype(str),
            x=_yoy["atual"],
            orientation="h",
            marker_color="#1565C0",
            text=_yoy["atual"].astype(int).astype(str),
            textposition="outside",
        ))
        fig.add_trace(go.Bar(
            name="Mesmo período ano anterior",
            y=_yoy["NATUREZA_APURADA"].astype(str),
            x=_yoy["anterior"],
            orientation="h",
            marker_color="#90CAF9",
            text=_yoy["anterior"].astype(int).astype(str),
            textposition="outside",
        ))
        _yoy_order = _yoy["NATUREZA_APURADA"].astype(str).tolist()
        fig.update_layout(
            barmode="group",
            title="Comparação com o Mesmo Período do Ano Anterior — Top 10 Naturezas",
            height=520,
            margin=dict(t=50, l=220, r=200, b=120),
            legend=dict(orientation="h", yanchor="bottom", y=-0.15),
            yaxis=dict(categoryorder="array", categoryarray=_yoy_order),
        )
        figs["yoy"] = fig

    # 4) Ranking por DP — empilhado por natureza (DP selecionada sempre 1ª + destaque)
    if not d["dp_rank"].empty:
        _f_obj_dp = d.get("filtros")
        _dp_pinned = bool(_f_obj_dp and getattr(_f_obj_dp, "dp_cod", None))
        _dp_rn = d.get("dp_rank_nat", pd.DataFrame())
        if not _dp_rn.empty and "NATUREZA_APURADA" in _dp_rn.columns and "DpGeoDes" in _dp_rn.columns:
            _order_des = d["dp_rank"]["DpGeoDes"].dropna().tolist()
            # No HTML estático, autorange="reversed" conflita com categoryorder="array"
            # e impede a renderização. Usar categoria invertida sem autorange.
            # _order_des_rev: ascendente (menor primeiro) → maior DP fica no topo.
            # Sem pd.Categorical para evitar serialização bdata no Plotly 6.x.
            _order_des_rev = list(reversed(_order_des))
            _dp_rn_plot = _dp_rn.copy()
            _dp_rn_plot["DpGeoDes"] = _dp_rn_plot["DpGeoDes"].astype(str)
            _dp_rn_plot["NATUREZA_APURADA"] = _dp_rn_plot["NATUREZA_APURADA"].astype(str)
            fig = px.bar(
                _dp_rn_plot.sort_values(["DpGeoDes", "NATUREZA_APURADA"]),
                x="N", y="DpGeoDes",
                color="NATUREZA_APURADA",
                orientation="h", barmode="stack",
                title="Ranking por Delegacia (DP) — Top 15 no Período (por natureza)",
                labels={"N": "Ocorrências", "DpGeoDes": "Delegacia",
                        "NATUREZA_APURADA": "Natureza"},
                color_discrete_sequence=_PALETTE,
            )
            # category_orders em px.bar não gera categoryarray no HTML estático
            # do Plotly 6.x — usar update_layout diretamente.
            # _order_des_rev: ascendente (pinada = última = topo do gráfico horizontal).
            fig.update_layout(
                height=max(480, 36 * len(_order_des) + 140),
                margin=dict(t=50, l=240, r=200, b=120),
                legend=dict(orientation="h", y=-0.12, x=0, font=dict(size=11)),
                yaxis=dict(categoryorder="array", categoryarray=_order_des_rev),
            )
        else:
            rev = d["dp_rank"].iloc[::-1]
            fig = px.bar(
                rev, x="N", y="DpGeoDes", orientation="h",
                title="Ranking por Delegacia (DP) — Top 15 no Período",
                labels={"N": "Ocorrências", "DpGeoDes": "Delegacia"},
                color="N", color_continuous_scale="Blues",
            )
            fig.update_layout(height=480, showlegend=False, margin=dict(t=50, l=220, r=80))

        # Destaca a DP do filtro: borda azul ao redor da barra + badge "★ recorte" à direita.
        # A DP pinada é sempre a ÚLTIMA em _order_des_rev (índice = len-1 = topo do gráfico).
        # Shapes em eixo categórico usam índice numérico (±0.5) para cobrir a altura total.
        if _dp_pinned and not d["dp_rank"].empty:
            _pinned_des = str(d["dp_rank"].iloc[0].get("DpGeoDes", ""))
            _pinned_idx = len(_order_des_rev) - 1
            # Fundo levemente azulado
            fig.add_shape(
                type="rect",
                xref="paper", yref="y",
                x0=0, x1=1,
                y0=_pinned_idx - 0.48,
                y1=_pinned_idx + 0.48,
                line=dict(color="rgba(0,0,0,0)", width=0),
                fillcolor="rgba(21, 101, 192, 0.08)",
                layer="below",
            )
            # Borda azul ao redor da barra inteira
            fig.add_shape(
                type="rect",
                xref="paper", yref="y",
                x0=0, x1=1,
                y0=_pinned_idx - 0.48,
                y1=_pinned_idx + 0.48,
                line=dict(color="#1565C0", width=2.5),
                fillcolor="rgba(0,0,0,0)",
                layer="above",
            )
            # Badge "★ recorte" ancorado à DIREITA, fora da área da barra
            fig.add_annotation(
                x=1, y=_pinned_idx,
                xref="paper", yref="y",
                text="★ recorte",
                showarrow=False,
                font=dict(color="#1565C0", size=10, family="Arial"),
                xanchor="left", yanchor="middle",
                bgcolor="rgba(255,255,255,0.95)",
                bordercolor="#1565C0",
                borderwidth=1,
                borderpad=4,
            )
        figs["ranking_dp"] = fig

    # 5) Evolução anual por natureza (área empilhada)
    if not d["evol_anual"].empty and len(d["anos_unicos"]) > 1:
        top5_nat = d["nat_counts"].head(5)["NATUREZA_APURADA"].tolist() if not d["nat_counts"].empty else []
        ev_top = d["evol_anual"][d["evol_anual"]["NATUREZA_APURADA"].isin(top5_nat)] if top5_nat else d["evol_anual"]
        if not ev_top.empty:
            ev_top = ev_top.copy()
            ev_top["NATUREZA_APURADA"] = ev_top["NATUREZA_APURADA"].astype(str)
            fig = px.bar(
                ev_top, x="ANO", y="N", color="NATUREZA_APURADA",
                title="Total Anual por Natureza",
                labels={"N": "Ocorrências", "ANO": "Ano", "NATUREZA_APURADA": "Natureza"},
                color_discrete_sequence=_PALETTE,
                barmode="stack",
            )
            fig.update_layout(
                legend=dict(orientation="h", yanchor="bottom", y=-0.35),
                margin=dict(t=50, b=140),
            )
            figs["evol_anual"] = fig

    # 9) Mapa de calor geral
    _calor_fig = _build_calor_figure(d, radius=calor_radius, opacity=calor_opacity)
    if _calor_fig is not None:
        figs["mapa_calor"] = _calor_fig

    # 10) Matriz hora × dia geral
    dias_ord   = ["Seg", "Ter", "Qua", "Qui", "Sex", "Sáb", "Dom"]
    faixas_ord = ["Madrugada", "Manhã", "Tarde", "Noite"]

    # Normalização dos valores brutos do parquet para os rótulos exibidos
    _DIA_NORM: dict[str, str] = {
        "1.DOMINGO":        "Dom",
        "2.SEGUNDA-FEIRA":  "Seg",
        "3.TERÇA-FEIRA":    "Ter",
        "4.QUARTA-FEIRA":   "Qua",
        "5.QUINTA-FEIRA":   "Qui",
        "6.SEXTA-FEIRA":    "Sex",
        "7.SÁBADO":         "Sáb",
    }
    _PERIODO_NORM: dict[str, str] = {
        "De madrugada": "Madrugada",
        "Pela manhã":   "Manhã",
        "A tarde":      "Tarde",
        "A noite":      "Noite",
    }

    def _norm_dia(v: str) -> str:
        """Normaliza rótulo de dia da semana do parquet para exibição curta."""
        for k, short in _DIA_NORM.items():
            if k in str(v):
                return short
        return str(v)

    def _faixa_to_periodo(fh: str) -> str:
        """Converte string de faixa horária ('00:01-06:00') para período do dia."""
        s = str(fh)[:2]
        if s == "00": return "Madrugada"
        if s == "06": return "Manhã"
        if s == "12": return "Tarde"
        if s == "18": return "Noite"
        return "Outros"

    def _matriz_hora_dia(df_mhd: pd.DataFrame, titulo: str) -> Optional[go.Figure]:
        # DESC_PERIODO tem valores como "De madrugada", "Pela manhã" — normaliza.
        # DIA_SEMANA tem valores como "2.SEGUNDA-FEIRA" — normaliza para "Seg".
        # Referência (2_Series_Temporais.py): FAIXA_HORA no eixo Y, DIA_SEMANA no X.
        col_p = "DESC_PERIODO" if "DESC_PERIODO" in df_mhd.columns else "FAIXA_HORA"
        if df_mhd.empty or not {"DIA_SEMANA", col_p, "N"}.issubset(df_mhd.columns):
            return None
        df_n = df_mhd.copy()
        df_n["_DIA"] = df_n["DIA_SEMANA"].map(_norm_dia)
        df_n["_PER"] = df_n[col_p].map(lambda x: _PERIODO_NORM.get(str(x), str(x)))
        # PERIODO como index (Y), DIA como colunas (X) — igual à aba de referência
        pivot = (
            df_n.groupby(["_PER", "_DIA"], observed=True)["N"]
            .sum().unstack(fill_value=0)
        )
        faixas = [x for x in faixas_ord if x in pivot.index]
        dias   = [x for x in dias_ord   if x in pivot.columns]
        if not faixas or not dias:
            return None
        pivot = pivot.reindex(index=faixas, columns=dias, fill_value=0)
        fig = px.imshow(
            pivot.values,
            x=dias, y=faixas,
            text_auto=True,
            color_continuous_scale="YlOrRd",
            title=titulo,
            labels={"x": "Dia da Semana", "y": "Período do Dia", "color": "Ocorrências"},
        )
        fig.update_layout(height=320, margin=dict(t=50))
        return fig

    def _matriz_dia_mes(df_dm: pd.DataFrame, titulo: str) -> Optional[go.Figure]:
        if df_dm.empty or not {"FAIXA_HORA", "DIA_MES", "N"}.issubset(df_dm.columns):
            return None
        # dia_mes.parquet não tem DESC_PERIODO — deriva período a partir de FAIXA_HORA
        df_dm = df_dm.copy()
        df_dm["PERIODO"] = df_dm["FAIXA_HORA"].map(_faixa_to_periodo)
        pivot = (
            df_dm.groupby(["PERIODO", "DIA_MES"], observed=True)["N"]
            .sum().unstack(fill_value=0)
        )
        faixas = [x for x in faixas_ord if x in pivot.index]
        if not faixas:
            return None
        pivot = pivot.reindex(index=faixas, fill_value=0)
        # DIA_MES colunas são numpy.int64 — isinstance(c, (int,float)) falha;
        # usar sorted direto já que DIA_MES só tem inteiros 1-31.
        # Garante que todos os dias 1-31 estejam presentes (mesmo com zero ocorrências)
        all_days = list(range(1, 32))
        pivot = pivot.reindex(columns=all_days, fill_value=0)
        dias_cols = all_days
        # Passa .values + x/y explícito (igual referência) para evitar problemas
        # de serialização Plotly 6.x com DataFrames categóricos.
        fig = px.imshow(
            pivot.values,
            x=[str(d) for d in dias_cols],
            y=faixas,
            text_auto=True,
            color_continuous_scale="YlOrRd",
            title=titulo,
            labels={"x": "Dia do Mês", "y": "Período do Dia", "color": "Ocorrências"},
        )
        fig.update_layout(height=300, margin=dict(t=50))
        return fig

    _fig_mhd = _matriz_hora_dia(d["mhd_f"], "Distribuição por Dia da Semana × Faixa Horária")
    if _fig_mhd:
        figs["matriz"] = _fig_mhd

    _fig_dm = _matriz_dia_mes(d.get("dia_mes_f", pd.DataFrame()),
                              "Distribuição por Dia do Mês × Faixa Horária")
    if _fig_dm:
        figs["matriz_dia_mes"] = _fig_dm

    # ── Figuras por indicador ─────────────────────────────────────────────────
    # Determina quais naturezas gerar: as selecionadas ou top-5
    f_obj = d.get("filtros")
    nat_selecionadas = (
        list(getattr(f_obj, "naturezas", []))
        if f_obj and getattr(f_obj, "naturezas", [])
        else (d["nat_counts"].head(5)["NATUREZA_APURADA"].tolist()
              if not d["nat_counts"].empty else [])
    )
    nat_selecionadas = nat_selecionadas[:6]  # máx 6 indicadores por relatório

    pts_all: pd.DataFrame = d.get("pontos_f", pd.DataFrame())
    mhd_all: pd.DataFrame = d.get("mhd_f", pd.DataFrame())
    dm_all:  pd.DataFrame = d.get("dia_mes_f", pd.DataFrame())

    for nat in nat_selecionadas:
        slug = re.sub(r"[^a-z0-9]", "_", nat.lower())[:40]
        total_nat = (
            int(d["nat_counts"].loc[d["nat_counts"]["NATUREZA_APURADA"] == nat, "N"].sum())
            if not d["nat_counts"].empty else 0
        )
        total_str = f"{total_nat:,}".replace(",", ".")

        # Mapa de calor por indicador
        if not pts_all.empty and "NATUREZA_APURADA" in pts_all.columns:
            pts_nat = pts_all[pts_all["NATUREZA_APURADA"] == nat]
            if not pts_nat.empty and {"LATITUDE", "LONGITUDE"}.issubset(pts_nat.columns):
                center_lat, center_lon, zoom = d.get("dp_map_center", (-23.5505, -46.6333, 11))
                if f_obj and getattr(f_obj, "dp_cod", None):
                    zoom = min(zoom + 1, 15)
                fig_c = px.density_mapbox(
                    pts_nat,
                    lat="LATITUDE", lon="LONGITUDE",
                    radius=calor_radius,
                    mapbox_style="open-street-map",
                    zoom=zoom,
                    center={"lat": center_lat, "lon": center_lon},
                    color_continuous_scale="YlOrRd",
                    opacity=calor_opacity,
                    title=f"Mapa de Calor — {nat} ({total_str} registros)",
                )
                fig_c.update_layout(
                    margin=dict(l=0, r=0, t=50, b=0), height=440,
                    legend=dict(orientation="h", yanchor="bottom", y=0.01,
                                xanchor="left", x=0.01,
                                bgcolor="rgba(255,255,255,0.85)", bordercolor="#cccccc", borderwidth=1),
                )
                if f_obj and getattr(f_obj, "dp_cod", None):
                    _outline_nat = _dp_outline_trace(f_obj.dp_cod)
                    if _outline_nat:
                        fig_c.add_trace(_outline_nat)
                figs[f"calor_nat_{slug}"] = fig_c

        # Matriz hora × dia por indicador
        if not mhd_all.empty and "NATUREZA_APURADA" in mhd_all.columns:
            mhd_nat = mhd_all[mhd_all["NATUREZA_APURADA"] == nat]
            fig_m = _matriz_hora_dia(mhd_nat,
                                     f"Dia da Semana × Faixa Horária — {nat}")
            if fig_m:
                figs[f"hora_dia_nat_{slug}"] = fig_m

        # Matriz dia do mês × faixa hora por indicador — uma por mês
        if not dm_all.empty and "NATUREZA_APURADA" in dm_all.columns:
            dm_nat = dm_all[dm_all["NATUREZA_APURADA"] == nat]
            # Geral (todos os meses agregados)
            fig_d = _matriz_dia_mes(dm_nat, f"Dia do Mês × Faixa Horária — {nat} (período completo)")
            if fig_d:
                figs[f"hora_dm_nat_{slug}"] = fig_d
            # Uma matriz por mês
            if not dm_nat.empty and "ANO" in dm_nat.columns and "MES" in dm_nat.columns:
                _meses_dm = sorted(dm_nat[["ANO", "MES"]].drop_duplicates().values.tolist())
                import calendar as _cal
                _MESES_PT_DM = {1:"Janeiro",2:"Fevereiro",3:"Março",4:"Abril",
                                5:"Maio",6:"Junho",7:"Julho",8:"Agosto",
                                9:"Setembro",10:"Outubro",11:"Novembro",12:"Dezembro"}
                for _ano_dm, _mes_dm in _meses_dm:
                    _dm_mes = dm_nat[(dm_nat["ANO"] == _ano_dm) & (dm_nat["MES"] == _mes_dm)]
                    _mes_label = f"{_MESES_PT_DM.get(int(_mes_dm), str(_mes_dm))}/{int(_ano_dm)}"
                    fig_dm_mes = _matriz_dia_mes(
                        _dm_mes,
                        f"Dia do Mês × Faixa Horária — {nat} · {_mes_label}"
                    )
                    if fig_dm_mes:
                        figs[f"hora_dm_nat_{slug}_m{int(_ano_dm)}{int(_mes_dm):02d}"] = fig_dm_mes


    # ── Quintiliano — Quando? (Período do dia + Dia da semana) ─────────────
    _ORDEM_PER = ["De Madrugada", "Pela Manhã", "A Tarde", "A Noite"]
    _CORES_PER = {
        "De Madrugada": "#1e3a5f",
        "Pela Manhã":   "#f59e0b",
        "A Tarde":      "#ef4444",
        "A Noite":      "#6d28d9",
    }

    def _faixa_to_periodo_rpt(faixa: str) -> str:
        hora = faixa.split(chr(8211))[0].split("–")[0].strip()
        if hora in ("00:00", "00:01"): return "De Madrugada"
        if hora.startswith("06"): return "Pela Manhã"
        if hora.startswith("12"): return "A Tarde"
        if hora.startswith("18"): return "A Noite"
        return "De Madrugada"

    _mhd = d.get("mhd_f", pd.DataFrame())
    if not _mhd.empty and {"FAIXA_HORA", "DIA_SEMANA", "N"}.issubset(_mhd.columns):
        _hdm_per = _mhd.copy()
        if "DESC_PERIODO" in _hdm_per.columns:
            _nulos = _hdm_per["DESC_PERIODO"].isna() | (_hdm_per["DESC_PERIODO"].astype(str).str.strip() == "")
            if _nulos.any():
                _hdm_per.loc[_nulos, "DESC_PERIODO"] = (
                    _hdm_per.loc[_nulos, "FAIXA_HORA"].astype(str).str.strip().map(_faixa_to_periodo_rpt)
                )
            _hdm_per["DESC_PERIODO"] = _hdm_per["DESC_PERIODO"].astype(str).str.strip().str.title()
        else:
            _hdm_per["DESC_PERIODO"] = _hdm_per["FAIXA_HORA"].astype(str).str.strip().map(_faixa_to_periodo_rpt)

        # Período do dia — barras com cor fixa por período (igual à aba Gráficos)
        _per_agg = (
            _hdm_per.groupby("DESC_PERIODO", as_index=False, observed=True)["N"].sum()
            .dropna(subset=["DESC_PERIODO"])
        )
        _per_agg["DESC_PERIODO"] = _per_agg["DESC_PERIODO"].astype(str)
        # Ordena por volume (maior→menor de cima pra baixo):
        # em horizontal, o primeiro da lista fica na base → passamos ascendente
        _per_agg = _per_agg.sort_values("N", ascending=True)
        _total_per = _per_agg["N"].sum() or 1
        _per_agg["PCT"] = _per_agg["N"] / _total_per * 100
        _per_agg["COR"] = _per_agg["DESC_PERIODO"].map(_CORES_PER).fillna("#9ca3af")
        fig_per = go.Figure(go.Bar(
            x=_per_agg["N"],
            y=_per_agg["DESC_PERIODO"],
            orientation="h",
            marker_color=_per_agg["COR"].tolist(),
            text=[f"{n:,.0f}  ({p:.1f}%)".replace(",", ".")
                  for n, p in zip(_per_agg["N"], _per_agg["PCT"])],
            textposition="outside",
            hovertemplate="<b>%{y}</b><br>%{x:,.0f} ocorrências<extra></extra>",
        ))
        fig_per.update_layout(
            height=340, showlegend=False,
            margin=dict(l=140, r=200, t=40, b=60),
            xaxis_title="Ocorrências", yaxis_title=None,
            title=dict(text="Período do dia", font=dict(size=13)),
            yaxis=dict(categoryorder="array",
                       categoryarray=_per_agg["DESC_PERIODO"].tolist()),
        )
        figs["quando_periodo"] = fig_per

        # Dia da semana — barras com vermelho nos fins de semana (igual à aba Gráficos)
        _dia_agg = _mhd.groupby("DIA_SEMANA", as_index=False, observed=True)["N"].sum()
        _dia_agg["DIA_ORD"] = _dia_agg["DIA_SEMANA"].str.extract(r"^(\d+)\.")[0].astype(float)
        _dia_agg["DIA_LABEL"] = _dia_agg["DIA_SEMANA"].str.replace(r"^\d+\.", "", regex=True).str.title()
        _dia_agg = _dia_agg.sort_values("DIA_ORD")
        _total_dia = _dia_agg["N"].sum() or 1
        _dia_agg["PCT"] = _dia_agg["N"] / _total_dia * 100
        _cores_dia = [
            "#dc2626" if int(d_) in (1, 7) else "#3b82f6"
            for d_ in _dia_agg["DIA_ORD"].fillna(0).astype(int).tolist()
        ]
        fig_dia = go.Figure(go.Bar(
            x=_dia_agg["DIA_LABEL"], y=_dia_agg["N"],
            marker_color=_cores_dia,
            text=[f"{n:,.0f}<br>({p:.1f}%)".replace(",", ".")
                  for n, p in zip(_dia_agg["N"], _dia_agg["PCT"])],
            textposition="outside",
            hovertemplate="<b>%{x}</b><br>%{y:,.0f} ocorrências<extra></extra>",
        ))
        fig_dia.update_layout(
            height=380, showlegend=False,
            margin=dict(l=10, r=10, t=40, b=100),
            xaxis_title=None, yaxis_title="Ocorrências",
            title=dict(text="Dia da semana (🔴 fim de semana)", font=dict(size=13)),
            yaxis=dict(range=[0, _dia_agg["N"].max() * 1.35]),
        )
        figs["quando_dia_semana"] = fig_dia

    # ── Quintiliano — Onde? (Tipo de local) ───────────────────────────────
    _tlp_f: pd.DataFrame = d.get("tlp_f", pd.DataFrame())
    if not _tlp_f.empty and "DESCR_TIPOLOCAL" in _tlp_f.columns:
        _local_agg = (
            _tlp_f.groupby("DESCR_TIPOLOCAL", as_index=False, observed=True)["N"].sum()
            .dropna(subset=["DESCR_TIPOLOCAL"])
        )
        _total_loc_g = _local_agg["N"].sum() or 1
        _local_sem_vp = _local_agg[_local_agg["DESCR_TIPOLOCAL"].str.strip().str.lower() != "via pública"]
        # Ascendente → maior fica no topo do gráfico horizontal
        _top_local = _local_sem_vp.sort_values("N", ascending=True).head(15)
        _total_loc = _top_local["N"].sum() or 1
        _top_local["PCT"] = _top_local["N"] / _total_loc * 100

        fig_local = go.Figure(go.Bar(
            x=_top_local["N"],
            y=_top_local["DESCR_TIPOLOCAL"],
            orientation="h",
            marker=dict(color=_top_local["N"].tolist(), colorscale="YlOrRd", showscale=False),
            text=[f"{n:,.0f}  ({p:.1f}%)".replace(",", ".")
                  for n, p in zip(_top_local["N"], _top_local["PCT"])],
            textposition="outside",
        ))
        fig_local.update_layout(
            height=480,
            margin=dict(l=260, r=200, t=40, b=60),
            xaxis_title="Subtraídos (celulares + veículos + objetos)",
            yaxis_title=None,
            title=dict(text="Onde? — Top 15 tipo de local (exceto Via Pública)", font=dict(size=13)),
            yaxis=dict(categoryorder="array",
                       categoryarray=_top_local["DESCR_TIPOLOCAL"].tolist()),
        )
        figs["onde_tipo_local"] = fig_local

        if "DESCR_PERIODO" in _tlp_f.columns:
            _top15_nomes = _top_local["DESCR_TIPOLOCAL"].tolist()
            _heat_df = (
                _tlp_f[_tlp_f["DESCR_TIPOLOCAL"].isin(_top15_nomes)]
                .groupby(["DESCR_TIPOLOCAL", "DESCR_PERIODO"], as_index=False, observed=True)["N"].sum()
                .dropna(subset=["DESCR_TIPOLOCAL", "DESCR_PERIODO"])
            )
            if not _heat_df.empty:
                _heat_pivot = _heat_df.pivot_table(
                    index="DESCR_TIPOLOCAL", columns="DESCR_PERIODO", values="N", fill_value=0,
                )
                _col_ord_h = [c for c in ["De Madrugada", "Pela Manhã", "A Tarde", "A Noite", "Hora Incerta"]
                              if c in _heat_pivot.columns]
                if _col_ord_h:
                    _heat_pivot = _heat_pivot[_col_ord_h]
                _heat_pivot = _heat_pivot.loc[_heat_pivot.sum(axis=1).sort_values(ascending=False).index]
                fig_heat = go.Figure(go.Heatmap(
                    z=_heat_pivot.values,
                    x=_heat_pivot.columns.tolist(),
                    y=_heat_pivot.index.tolist(),
                    colorscale="YlOrRd",
                    text=[[f"{v:,.0f}".replace(",", ".") for v in row] for row in _heat_pivot.values],
                    texttemplate="%{text}",
                ))
                fig_heat.update_layout(
                    height=460,
                    margin=dict(l=260, r=10, t=45, b=10),
                    xaxis_title=None, yaxis_title=None,
                    title=dict(text="Onde? — Local × Período do dia (subtraídos)", font=dict(size=13)),
                )
                figs["onde_local_periodo_heat"] = fig_heat

    # ── Quintiliano — Como? (Conduta criminal) ────────────────────────────
    _cond_f: pd.DataFrame = d.get("cond_f", pd.DataFrame())
    if not _cond_f.empty and "DESCR_CONDUTA" in _cond_f.columns:
        _cond_agg = _cond_f.groupby("DESCR_CONDUTA", as_index=False)["N"].sum()
        _outros_mask_c = _cond_agg["DESCR_CONDUTA"].str.strip().str.upper() == "OUTROS"
        _cond_sem_out = _cond_agg[~_outros_mask_c]
        # Ascendente → maior fica no topo do gráfico horizontal
        _top_cond = _cond_sem_out.sort_values("N", ascending=True).head(15)
        _total_cond = _top_cond["N"].sum() or 1
        _top_cond["PCT"] = _top_cond["N"] / _total_cond * 100

        fig_cond = go.Figure(go.Bar(
            x=_top_cond["N"],
            y=_top_cond["DESCR_CONDUTA"],
            orientation="h",
            marker=dict(color=_top_cond["N"].tolist(), colorscale="Purples", showscale=False),
            text=[f"{n:,.0f}  ({p:.1f}%)".replace(",", ".")
                  for n, p in zip(_top_cond["N"], _top_cond["PCT"])],
            textposition="outside",
        ))
        fig_cond.update_layout(
            height=480,
            margin=dict(l=240, r=200, t=40, b=60),
            xaxis_title="Ocorrências", yaxis_title=None,
            title=dict(text="Como? — Top 15 conduta criminal (exceto 'Outros')", font=dict(size=13)),
            yaxis=dict(categoryorder="array",
                       categoryarray=_top_cond["DESCR_CONDUTA"].tolist()),
        )
        figs["como_conduta"] = fig_cond

        _f_obj2 = d.get("filtros")
        _nats_sel = list(getattr(_f_obj2, "naturezas", [])) if _f_obj2 else []
        if _nats_sel and len(_nats_sel) <= 8 and "NATUREZA_APURADA" in _cond_f.columns:
            _top15_c = _top_cond["DESCR_CONDUTA"].tolist()
            _cn_df = (
                _cond_f[_cond_f["DESCR_CONDUTA"].isin(_top15_c)]
                .groupby(["DESCR_CONDUTA", "NATUREZA_APURADA"], as_index=False, observed=True)["N"].sum()
            )
            if not _cn_df.empty:
                _cn_pivot = _cn_df.pivot_table(
                    index="DESCR_CONDUTA", columns="NATUREZA_APURADA", values="N", fill_value=0,
                )
                _cn_pivot = _cn_pivot.loc[_cn_pivot.sum(axis=1).sort_values(ascending=False).index]
                fig_cn = go.Figure(go.Heatmap(
                    z=_cn_pivot.values,
                    x=_cn_pivot.columns.tolist(),
                    y=_cn_pivot.index.tolist(),
                    colorscale="Purples",
                    text=[[f"{v:,.0f}".replace(",", ".") for v in row] for row in _cn_pivot.values],
                    texttemplate="%{text}",
                ))
                fig_cn.update_layout(
                    height=420,
                    margin=dict(l=240, r=10, t=45, b=10),
                    xaxis_title=None, yaxis_title=None,
                    title=dict(text="Como? — Conduta × Natureza criminal", font=dict(size=13)),
                )
                figs["como_conduta_nat_heat"] = fig_cn

    # ── Evolução mensal — linha com marcadores (igual 2_Series_Temporais.py) ─
    _plot_data = d.get("mensal_top5", pd.DataFrame())
    _top5_nats = d.get("top5_nats", [])
    if not _plot_data.empty and "DATA" in _plot_data.columns and _top5_nats:
        _n_meses_ev = _plot_data["DATA"].nunique()
        if _n_meses_ev >= 2:
            _pal_ev = px.colors.qualitative.Set2
            _plot_data = _plot_data.copy()
            _plot_data["NATUREZA_APURADA"] = _plot_data["NATUREZA_APURADA"].astype(str)
            _fig_ev = px.line(
                _plot_data, x="DATA", y="N", color="NATUREZA_APURADA",
                color_discrete_sequence=_pal_ev,
                labels={"DATA": "Mês", "N": "Ocorrências",
                        "NATUREZA_APURADA": "Indicador"},
                markers=True,
            )
            _fig_ev.update_traces(
                mode="lines+markers",
                connectgaps=True,
                line=dict(width=2.5, shape="spline", smoothing=1.3),
                marker=dict(size=5),
            )
            # Linhas de tendência pontilhadas por indicador
            for _i_ev, _nat_ev in enumerate(_top5_nats):
                _nd_ev = (
                    _plot_data[_plot_data["NATUREZA_APURADA"] == _nat_ev]
                    .sort_values("DATA").dropna(subset=["DATA"])
                )
                if len(_nd_ev) < 2:
                    continue
                _xn_ev = _np.arange(len(_nd_ev))
                _coef_ev = _np.polyfit(_xn_ev, _nd_ev["N"].values, 1)
                _fig_ev.add_scatter(
                    x=_nd_ev["DATA"],
                    y=_np.polyval(_coef_ev, _xn_ev),
                    mode="lines",
                    name=f"Tend. {_nat_ev[:28]}",
                    line=dict(color=_pal_ev[_i_ev % len(_pal_ev)], width=1.5, dash="dot"),
                    showlegend=True,
                )
            _fig_ev.update_layout(
                height=420,
                margin=dict(l=10, r=10, t=10, b=140),
                yaxis_title="Ocorrências", xaxis_title=None,
                legend=dict(orientation="h", y=-0.28, x=0,
                            title=dict(text="<b>Indicador</b>")),
            )
            figs["evolucao_mensal"] = _fig_ev

    # ── Decomposição STL ──────────────────────────────────────────────────────
    _stl_ts = d.get("stl_ts", pd.Series(dtype="float64"))
    _STL_PERIOD = 12
    _STL_MIN_OBS = _STL_PERIOD * 2  # 24 meses
    if not _stl_ts.empty and len(_stl_ts) >= _STL_MIN_OBS:
        try:
            _decomp = _stats.stl_decompose(_stl_ts, period=_STL_PERIOD, robust=True)
            _decomp = _decomp.round(2)
            _n_meses_stl = len(_stl_ts)
            _fig_stl = go.Figure()
            _f_obj_stl = d.get("filtros")
            if _f_obj_stl is not None:
                _ini_ts = pd.Timestamp(_f_obj_stl.data_ini)
                _stl_inicio = _stl_ts.index.min()
                if _ini_ts > _stl_inicio:
                    _fig_stl.add_vrect(
                        x0=_ini_ts, x1=pd.Timestamp(_f_obj_stl.data_fim),
                        fillcolor="rgba(200, 16, 46, 0.08)",
                        line_width=0,
                        annotation_text="Período selecionado",
                        annotation_position="top left",
                        annotation_font_size=11,
                    )
            for _col_s, _color_s, _dash_s in [
                ("observed", "#1f4e79", "solid"),
                ("trend",    "#c8102e", "solid"),
                ("seasonal", "#2ca02c", "dot"),
                ("resid",    "#7f7f7f", "dash"),
            ]:
                _fig_stl.add_scatter(
                    x=_decomp.index, y=_decomp[_col_s],
                    name={"observed": "Observado", "trend": "Tendência",
                          "seasonal": "Sazonalidade", "resid": "Resíduo"}[_col_s],
                    mode="lines",
                    line=dict(color=_color_s, dash=_dash_s,
                              width=2 if _col_s != "resid" else 1),
                    hovertemplate="%{x|%b/%Y}<br>%{fullData.name}: %{y:.2f}<extra></extra>",
                )
            _fig_stl.update_layout(
                height=440,
                margin=dict(l=10, r=10, t=45, b=80),
                yaxis=dict(tickformat=".2f"),
                legend=dict(orientation="h", y=-0.15, x=0),
                title=dict(
                    text=(
                        f"STL · {_n_meses_stl} meses de dados "
                        f"({_stl_ts.index.min().strftime('%b/%Y')} → "
                        f"{_stl_ts.index.max().strftime('%b/%Y')})"
                    ),
                    font=dict(size=13),
                ),
            )
            figs["stl_decomp"] = _fig_stl
        except Exception:
            pass

    # ── Gauges YoY por natureza ───────────────────────────────────────────────
    _sfn = d.get("serie_full_nat", pd.DataFrame())
    _d_prev_ini_g = d.get("d_prev_ini")
    _d_prev_fim_g = d.get("d_prev_fim")
    _f_obj_g = d.get("filtros")

    def _sum_range_rpt(_df: pd.DataFrame, _d_ini, _d_fim, _nat: str | None = None) -> int:
        if _df.empty:
            return 0
        if "DATA" in _df.columns:
            _s = pd.to_datetime(_df["DATA"], errors="coerce")
        else:
            return 0
        _m = _s.between(pd.Timestamp(_d_ini), pd.Timestamp(_d_fim))
        if _nat is not None and "NATUREZA_APURADA" in _df.columns:
            _m &= _df["NATUREZA_APURADA"] == _nat
        return int(_df.loc[_m, "N"].sum())

    if (not _sfn.empty and _f_obj_g is not None
            and _d_prev_ini_g is not None and _d_prev_fim_g is not None):
        _d_ini_g = _f_obj_g.data_ini
        _d_fim_g = _f_obj_g.data_fim
        _nats_gauge = nat_selecionadas if nat_selecionadas else _top5_nats
        for _nat_g in _nats_gauge:
            _slug_g = re.sub(r"[^a-z0-9]", "_", _nat_g.lower())[:40]
            _atual_g = _sum_range_rpt(_sfn, _d_ini_g, _d_fim_g, _nat=_nat_g)
            _prev_g  = _sum_range_rpt(_sfn, _d_prev_ini_g, _d_prev_fim_g, _nat=_nat_g)
            # Build gauge
            if _prev_g > 0:
                _delta_pct_g = (_atual_g - _prev_g) / _prev_g * 100.0
            else:
                _delta_pct_g = None
            _gauge_val_g = 0.0 if _delta_pct_g is None else max(-200.0, min(200.0, _delta_pct_g))
            if _delta_pct_g is None:
                _bar_color_g = "#9ca3af"
            elif _delta_pct_g <= -10:
                _bar_color_g = "#15803d"
            elif _delta_pct_g <= 0:
                _bar_color_g = "#65a30d"
            elif _delta_pct_g <= 10:
                _bar_color_g = "#f59e0b"
            else:
                _bar_color_g = "#dc2626"
            _fig_g = go.Figure(go.Indicator(
                mode="gauge+number+delta" if _delta_pct_g is not None else "gauge+number",
                value=_atual_g,
                number={"valueformat": ",.0f"},
                delta=(
                    {"reference": _prev_g, "relative": True, "valueformat": ".1%",
                     "increasing": {"color": "#dc2626"},
                     "decreasing": {"color": "#15803d"}}
                    if _delta_pct_g is not None else None
                ),
                title={"text": f"<b>{_nat_g}</b>", "font": {"size": 13}},
                domain={"x": [0, 1], "y": [0, 1]},
                gauge={
                    "axis": {"range": [-50, 50], "tickformat": ".0f",
                             "ticksuffix": "%", "tickfont": {"size": 9}},
                    "bar": {"color": _bar_color_g, "thickness": 0.35},
                    "bgcolor": "#f3f4f6",
                    "borderwidth": 0,
                    "steps": [
                        {"range": [-50, -10], "color": "#dcfce7"},
                        {"range": [-10,   0], "color": "#fef3c7"},
                        {"range": [  0,  10], "color": "#fed7aa"},
                        {"range": [ 10,  50], "color": "#fee2e2"},
                    ],
                    "threshold": {
                        "line": {"color": "#0C2B4E", "width": 2.5},
                        "thickness": 0.9, "value": _gauge_val_g,
                    },
                },
            ))
            _fig_g.update_layout(
                height=240, margin=dict(l=20, r=20, t=50, b=20),
                paper_bgcolor="white",
            )
            figs[f"gauge_yoy_{_slug_g}"] = _fig_g

    # ── Logradouro ranking ────────────────────────────────────────────────
    _log_f: pd.DataFrame = d.get("log_f", pd.DataFrame())
    if not _log_f.empty and {"LOGRADOURO", "BAIRRO", "N"}.issubset(_log_f.columns):
        _rub_col = "RUBRICA" if "RUBRICA" in _log_f.columns else None
        if _rub_col:
            _top5_rub = (
                _log_f.groupby("RUBRICA", observed=True)["N"].sum()
                .nlargest(5).index.tolist()
            )
            _log_f = _log_f.copy()
            _log_f["RUBRICA"] = _log_f["RUBRICA"].astype(object).where(
                _log_f["RUBRICA"].isin(_top5_rub), other="Outros"
            )
            _log_agg = _log_f.groupby(["LOGRADOURO", "BAIRRO", "RUBRICA"], as_index=False, observed=True)["N"].sum()
        else:
            _log_agg = _log_f.groupby(["LOGRADOURO", "BAIRRO"], as_index=False, observed=True)["N"].sum()
        # já agregado: volta de category para texto comum
        _log_agg = _log_agg.astype({"LOGRADOURO": object, "BAIRRO": object})
        _top_log = (
            _log_agg.groupby(["LOGRADOURO", "BAIRRO"], as_index=False)["N"].sum()
            .sort_values("N", ascending=False).head(20)
        )
        _top_log["__label__"] = _top_log["LOGRADOURO"].str.title() + " · " + _top_log["BAIRRO"]
        # Ascendente: menor primeiro → maior fica no topo do gráfico horizontal.
        # Sem pd.Categorical para evitar serialização bdata no Plotly 6.x.
        _order_log = _top_log["__label__"].tolist()[::-1]
        if _rub_col:
            _top_log_agg = _log_agg[_log_agg["LOGRADOURO"].isin(_top_log["LOGRADOURO"])].copy()
            _top_log_agg["__label__"] = _top_log_agg["LOGRADOURO"].str.title() + " · " + _top_log_agg["BAIRRO"]
            _top_log_agg["__label__"] = _top_log_agg["__label__"].astype(str)
            _top_log_agg["RUBRICA"] = _top_log_agg["RUBRICA"].astype(str)
            fig_log = px.bar(
                _top_log_agg.sort_values(["__label__", "RUBRICA"]),
                x="N", y="__label__",
                color="RUBRICA",
                orientation="h",
                barmode="stack",
                color_discrete_sequence=_PALETTE,
                labels={"__label__": "Logradouro · Bairro", "N": "Subtraídos", "RUBRICA": "Rubrica"},
            )
        else:
            _top_log["__label__"] = _top_log["__label__"].astype(str)
            fig_log = px.bar(
                _top_log.sort_values("__label__"),
                x="N", y="__label__",
                orientation="h",
                color_discrete_sequence=_PALETTE,
                labels={"__label__": "Logradouro · Bairro", "N": "Subtraídos"},
            )
        # category_orders em px.bar não gera categoryarray no HTML estático do Plotly 6.x
        fig_log.update_layout(
            height=620,
            margin=dict(l=280, r=200, t=40, b=120),
            xaxis_title="Subtraídos (celulares + veículos + objetos)", yaxis_title=None,
            legend=dict(orientation="h", y=-0.12, x=0),
            title=dict(text="Ranking de Logradouros — Top 20", font=dict(size=13)),
            yaxis=dict(categoryorder="array", categoryarray=_order_log),
        )
        figs["logradouro_ranking"] = fig_log

    return figs


# ---------------------------------------------------------------------------
# Insights
# ---------------------------------------------------------------------------

def generate_insights(d: dict) -> str:
    """Gera insights: Claude → Gemini Flash → regras analíticas."""
    try:
        return _insights_claude(d)
    except Exception:
        pass
    try:
        return _insights_gemini(d)
    except Exception:
        pass
    return _insights_rules(d)


def _insights_rules(d: dict) -> str:
    f = d["filtros"]
    total = d["total_periodo"]
    delta = d["delta_yoy"]
    escopo = f"Delegacia **{f.dp_des}**" if f.dp_cod else "**SP-Capital (toda a cidade)**"
    nat_counts = d["nat_counts"]
    dp_rank = d["dp_rank"]
    mhd_f = d["mhd_f"]

    blocos = []

    # Parágrafo 1 — contexto e volume
    p1 = (
        f"O presente relatório analisa os registros criminais de {escopo} "
        f"no período de **{f.data_ini.strftime('%d/%m/%Y')}** a "
        f"**{f.data_fim.strftime('%d/%m/%Y')}**. "
        f"Foram registradas **{total:,} ocorrências** no intervalo analisado."
        .replace(",", ".")
    )
    if f.naturezas:
        p1 += f" A análise está filtrada para: {', '.join(f.naturezas[:5])}{'...' if len(f.naturezas) > 5 else ''}."
    blocos.append(p1)

    # Parágrafo 2 — tendência YoY
    total_anterior = d.get("total_periodo_anterior", 0)
    d_prev_ini = d.get("d_prev_ini")
    d_prev_fim = d.get("d_prev_fim")
    if total_anterior > 0:
        dir_str = "elevação" if delta > 0 else "redução"
        sinal_emoji = "⚠️" if delta > 10 else ("✅" if delta < -5 else "➡️")
        periodo_anterior_label = (
            f"{d_prev_ini.strftime('%d/%m/%Y')} a {d_prev_fim.strftime('%d/%m/%Y')}"
            if d_prev_ini and d_prev_fim else "mesmo período do ano anterior"
        )
        p2 = (
            f"{sinal_emoji} No período analisado foram registradas **{total:,}** ocorrências, "
            f"representando uma {dir_str} de **{abs(delta):.1f}%** em relação ao período "
            f"equivalente anterior ({periodo_anterior_label}, **{total_anterior:,}** ocorrências)."
            .replace(",", ".")
        )
        if delta > 15:
            p2 += " Variação expressiva que merece atenção operacional prioritária."
        elif delta > 5:
            p2 += " Variação moderada de alta que requer monitoramento contínuo."
        elif delta < -10:
            p2 += " Variação favorável, indicando possível resultado positivo das ações preventivas."
        elif delta < -3:
            p2 += " Leve redução, tendência a ser confirmada nos próximos meses."
        blocos.append(p2)

    # Parágrafo 3 — naturezas predominantes
    if not nat_counts.empty:
        top3 = nat_counts.head(3)
        linhas_nat = []
        for _, row in top3.iterrows():
            pct = row["N"] / total * 100 if total else 0
            linhas_nat.append(
                f"**{row['NATUREZA_APURADA']}** ({int(row['N']):,} · {pct:.1f}%)".replace(",", ".")
            )
        p3 = (
            "As naturezas criminais mais frequentes no período foram: "
            + ", ".join(linhas_nat) + ". "
        )
        if not nat_counts.empty:
            top1_pct = nat_counts.iloc[0]["N"] / total * 100 if total else 0
            if top1_pct > 40:
                p3 += (
                    f"A natureza **{nat_counts.iloc[0]['NATUREZA_APURADA']}** "
                    f"concentra {top1_pct:.0f}% do volume total, "
                    f"indicando forte dominância deste tipo criminal no recorte."
                )
        blocos.append(p3)

    # Parágrafo 4 — ranking de DPs
    if not dp_rank.empty and not f.dp_cod:
        top3_dp = dp_rank.head(3)
        linhas_dp = [
            f"**{r['DpGeoDes']}** ({int(r['N']):,})".replace(",", ".")
            for _, r in top3_dp.iterrows()
        ]
        total_dp_top3 = int(top3_dp["N"].sum())
        pct_top3 = total_dp_top3 / total * 100 if total else 0
        p4 = (
            f"As delegacias com maior volume de ocorrências foram: {', '.join(linhas_dp)}. "
            f"As três primeiras concentram **{pct_top3:.1f}%** do total registrado no período."
        )
        blocos.append(p4)

    # Parágrafo 5 — padrão temporal (hora × dia)
    if not mhd_f.empty and {"FAIXA_HORA", "DIA_SEMANA", "N"}.issubset(mhd_f.columns):
        faixa_tot = mhd_f.groupby("FAIXA_HORA", observed=True)["N"].sum()
        dia_tot = mhd_f.groupby("DIA_SEMANA", observed=True)["N"].sum()
        pico_faixa = faixa_tot.idxmax()
        pico_dia = dia_tot.idxmax()
        pico_dia_label = (
            str(pico_dia).split(".", 1)[-1].replace("-", " ").title()
            if "." in str(pico_dia) else str(pico_dia)
        )
        pct_faixa = faixa_tot[pico_faixa] / faixa_tot.sum() * 100 if faixa_tot.sum() > 0 else 0
        # Segunda faixa mais crítica
        faixa_ord = faixa_tot.sort_values(ascending=False)
        segunda_faixa = faixa_ord.index[1] if len(faixa_ord) > 1 else ""
        pct_segunda = faixa_ord.iloc[1] / faixa_tot.sum() * 100 if len(faixa_ord) > 1 else 0
        p5 = (
            f"A análise temporal revela maior concentração de ocorrências na faixa "
            f"**{pico_faixa}** ({pct_faixa:.1f}% dos registros)"
        )
        if segunda_faixa:
            p5 += f", seguida por **{segunda_faixa}** ({pct_segunda:.1f}%)"
        p5 += (
            f", com maior incidência às **{pico_dia_label}s**. "
            "Esses padrões podem subsidiar o planejamento de rondas e reforço de efetivo "
            "nos horários e dias de maior incidência."
        )
        blocos.append(p5)

    # Parágrafo 5b — pico por dia do mês
    dia_mes_f = d.get("dia_mes_f")
    if dia_mes_f is not None and not dia_mes_f.empty and "DIA_MES" in dia_mes_f.columns:
        dm_tot = dia_mes_f.groupby("DIA_MES")["N"].sum()
        if not dm_tot.empty:
            pico_dm = int(dm_tot.idxmax())
            pct_dm = dm_tot[pico_dm] / dm_tot.sum() * 100 if dm_tot.sum() > 0 else 0
            p5b = (
                f"Em relação à distribuição por dia do mês, o dia **{pico_dm}** apresenta "
                f"o maior volume (**{int(dm_tot[pico_dm]):,}** ocorrências, {pct_dm:.1f}% do total). "
                "Esse dado pode orientar o planejamento mensal de reforço operacional."
            )
            blocos.append(p5b)

    # Parágrafo 6 — observação de uso
    blocos.append(
        "_Nota: este relatório é gerado automaticamente com base nos registros da SSP-SP "
        "disponíveis na base de dados do portal. Os dados podem estar sujeitos a "
        "atualizações e reprocessamentos pela fonte oficial._"
    )

    return "\n\n".join(blocos)


def _build_insights_prompt(d: dict) -> str:
    """Monta o prompt analítico compartilhado por Claude e Gemini."""
    f = d["filtros"]
    d_prev_ini = d["d_prev_ini"]
    d_prev_fim = d["d_prev_fim"]
    escopo = f"Delegacia {f.dp_des}" if f.dp_cod else "SP-Capital (toda a cidade)"

    # --- Top 10 naturezas -------------------------------------------------------
    nat_str = "\n".join(
        f"  {i+1}. {r['NATUREZA_APURADA']}: {int(r['N']):,} ocorrencias"
        for i, (_, r) in enumerate(d["nat_counts"].head(10).iterrows())
    ) if not d["nat_counts"].empty else "  (sem dados)"

    # --- Top 5 DPs (só quando sem filtro de DP) ---------------------------------
    dp_str = ""
    if not d["dp_rank"].empty and not f.dp_cod:
        dp_str = "\nTop 5 Delegacias com maior volume:\n" + "\n".join(
            f"  {i+1}. {r['DpGeoDes']}: {int(r['N']):,}"
            for i, (_, r) in enumerate(d["dp_rank"].head(5).iterrows())
        )

    # --- Comparativo YoY por natureza (top 5) -----------------------------------
    yoy_str = ""
    if not d["yoy_df"].empty and d["total_periodo_anterior"] > 0:
        linhas = []
        for _, row in d["yoy_df"].head(5).iterrows():
            var = row.get("variacao_pct", float("nan"))
            if pd.isna(var):
                var_str = "nova natureza"
            else:
                var_str = f"{var:+.1f}%"
            linhas.append(
                f"  {row['NATUREZA_APURADA']}: {int(row['atual']):,} atual"
                f" vs {int(row['anterior']):,} anterior ({var_str})"
            )
        yoy_str = (
            f"\nComparativo por natureza"
            f" ({f.data_ini.strftime('%d/%m/%Y')}-{f.data_fim.strftime('%d/%m/%Y')}"
            f" vs {d_prev_ini.strftime('%d/%m/%Y')}-{d_prev_fim.strftime('%d/%m/%Y')}):\n"
            + "\n".join(linhas)
        )

    # --- Padrão hora × dia -------------------------------------------------------
    mhd_str = "  Dados de hora/dia nao disponiveis para este filtro."
    if not d["mhd_f"].empty and {"FAIXA_HORA", "DIA_SEMANA", "N"}.issubset(d["mhd_f"].columns):
        faixa_tot = d["mhd_f"].groupby("FAIXA_HORA", observed=True)["N"].sum()
        dia_tot   = d["mhd_f"].groupby("DIA_SEMANA",  observed=True)["N"].sum()
        pico_faixa = faixa_tot.idxmax()
        pico_dia   = dia_tot.idxmax()
        pico_dia_label = (
            str(pico_dia).split(".", 1)[-1].replace("-", " ").title()
            if "." in str(pico_dia) else str(pico_dia)
        )
        pct_faixa = faixa_tot[pico_faixa] / faixa_tot.sum() * 100 if faixa_tot.sum() > 0 else 0
        # Distribuição completa por faixa
        faixas_detalhe = "  ".join(
            f"{faixa}: {int(n):,} ({n/faixa_tot.sum()*100:.1f}%)"
            for faixa, n in faixa_tot.sort_index().items()
        )
        mhd_str = (
            f"Pico: faixa {pico_faixa} ({pct_faixa:.1f}%), dia {pico_dia_label}.\n"
            f"  Distribuicao por faixa: {faixas_detalhe}"
        )

    # --- Pico por dia do mês -----------------------------------------------------
    dm_str = ""
    if d.get("dia_mes_f") is not None and not d["dia_mes_f"].empty:
        dm_tot = d["dia_mes_f"].groupby("DIA_MES")["N"].sum()
        if not dm_tot.empty:
            pico_dm = int(dm_tot.idxmax())
            pct_dm = dm_tot[pico_dm] / dm_tot.sum() * 100 if dm_tot.sum() > 0 else 0
            dm_str = f"\nPico por dia do mes: dia {pico_dm} ({int(dm_tot[pico_dm]):,} ocorrencias, {pct_dm:.1f}% do total)."

    # --- Tendência dos últimos meses ---------------------------------------------
    trend_str = ""
    if not d["serie_total"].empty and len(d["serie_total"]) >= 2:
        ultimos = d["serie_total"].tail(4)
        linhas_t = [
            f"  {str(row['DATA'])[:7]}: {int(row['N']):,} ocorrencias"
            for _, row in ultimos.iterrows()
        ]
        trend_str = "\nEvolucao recente (ultimos meses no periodo):\n" + "\n".join(linhas_t)

    # --- Variação total ----------------------------------------------------------
    if d["total_periodo_anterior"] > 0:
        delta_label = (
            f"{d['delta_yoy']:+.1f}% em relacao ao mesmo periodo do ano anterior"
            f" ({d['total_periodo_anterior']:,} ocorrencias de"
            f" {d_prev_ini.strftime('%d/%m/%Y')} a {d_prev_fim.strftime('%d/%m/%Y')})"
        )
    else:
        delta_label = "sem periodo anterior disponivel para comparacao"

    return f"""Voce e um analista senior de seguranca publica. Analise os dados criminais abaixo \
e produza SOMENTE paragrafos analiticos em portugues — sem cabecalhos de documento, \
sem campos como ASSUNTO, DATA, DESTINATARIO, RELATORIO ou qualquer preambulo de oficio. \
Comece diretamente com o conteudo analitico.

Estruture em **5 a 6 paragrafos** cobrindo obrigatoriamente:
1. Volume total e variacao percentual YoY com numeros absolutos
2. Naturezas criminais dominantes com percentuais sobre o total
3. Naturezas em crescimento acelerado ou queda relevante (use os dados YoY)
4. Padrao temporal: faixa horaria e dia da semana de maior incidencia
5. Pico por dia do mes (se disponivel) e implicacoes para escalonamento de efetivo
6. Recomendacoes operacionais especificas (reforco de efetivo, rondas, acoes preventivas)

Regras de formatacao:
- Use **negrito** para numeros e conclusoes-chave
- Cite numeros absolutos E percentuais; evite afirmacoes vagas
- NAO use listas numeradas — apenas paragrafos corridos
- NAO inclua nenhum cabecalho, rodape ou campo de documento formal

DADOS DO RELATORIO:
Periodo analisado: {f.data_ini.strftime('%d/%m/%Y')} a {f.data_fim.strftime('%d/%m/%Y')}
Escopo geografico: {escopo}
Naturezas filtradas: {', '.join(f.naturezas) if f.naturezas else 'todas as naturezas'}
Total de ocorrencias no periodo: {d['total_periodo']:,}
Variacao YoY: {delta_label}

Top 10 naturezas criminais:
{nat_str}
{yoy_str}
{dp_str}

Padrao temporal (hora x dia da semana):
{mhd_str}
{dm_str}
{trend_str}
"""


def _insights_claude(d: dict) -> str:
    """Insights via Claude (Anthropic API)."""
    try:
        import anthropic  # type: ignore
    except ImportError:
        raise RuntimeError("anthropic nao instalado")
    api_key = _get_api_key("ANTHROPIC_API_KEY")
    if not api_key:
        raise RuntimeError("ANTHROPIC_API_KEY nao configurada")

    client = anthropic.Anthropic(api_key=api_key)
    msg = client.messages.create(
        model="claude-sonnet-4-6",
        max_tokens=1200,
        messages=[{"role": "user", "content": _build_insights_prompt(d)}],
    )
    return msg.content[0].text


def _insights_gemini(d: dict) -> str:
    """Insights via Gemini 2.0 Flash (Google AI — tier gratuito).

    Requer: pip install google-genai
    Chave:  GOOGLE_API_KEY (aistudio.google.com → Get API key — sem cartão)
    """
    try:
        from google import genai  # type: ignore
    except ImportError:
        raise RuntimeError("google-genai nao instalado")
    api_key = _get_api_key("GOOGLE_API_KEY")
    if not api_key:
        raise RuntimeError("GOOGLE_API_KEY nao configurada")

    client = genai.Client(api_key=api_key)
    prompt = _build_insights_prompt(d)
    # Tenta modelos em ordem de preferência (gratuitos disponíveis)
    for _model in ("gemini-2.5-flash-lite", "gemini-2.0-flash", "gemini-2.5-flash"):
        try:
            response = client.models.generate_content(model=_model, contents=prompt)
            return response.text
        except Exception:
            continue
    raise RuntimeError("Nenhum modelo Gemini disponivel no momento")


# ---------------------------------------------------------------------------
# Criminal Quiz — perguntas livres sobre os dados
# ---------------------------------------------------------------------------

def _build_quiz_system(d: dict) -> str:
    """Constrói o system-prompt do quiz com resumo dos dados disponíveis."""
    f = d.get("filtros")
    total = d["total_periodo"]

    # Escopo e período — suporta gather() filtrado e gather_full()
    if f is not None:
        escopo      = f"Delegacia {f.dp_des}" if f.dp_cod else "SP-Capital (toda a cidade)"
        periodo_str = (f"{f.data_ini.strftime('%d/%m/%Y')} a "
                       f"{f.data_fim.strftime('%d/%m/%Y')}")
        nat_label   = ", ".join(f.naturezas) if f.naturezas else "todas"
    else:
        escopo      = d.get("escopo_label", "SP-Capital (base completa)")
        periodo_str = d.get("periodo_label", "todos os dados disponíveis")
        nat_label   = "todas (base completa, sem filtro)"

    anos = d.get("anos_unicos", [])
    anos_str = ", ".join(str(a) for a in anos) if anos else "N/D"

    nat_str = "\n".join(
        f"  {i+1}. {r['NATUREZA_APURADA']}: {int(r['N']):,} ocorrências"
        f" ({r['N']/total*100:.1f}%)"
        for i, (_, r) in enumerate(d["nat_counts"].head(15).iterrows())
    ) if not d["nat_counts"].empty and total > 0 else "  (sem dados)"

    dp_str = ""
    if not d["dp_rank"].empty:
        dp_str = "\nTop 5 delegacias por volume:\n" + "\n".join(
            f"  {i+1}. {r['DpGeoDes']}: {int(r['N']):,}"
            for i, (_, r) in enumerate(d["dp_rank"].head(5).iterrows())
        )

    yoy_str = ""
    d_prev_ini, d_prev_fim = d.get("d_prev_ini"), d.get("d_prev_fim")
    if not d["yoy_df"].empty:
        linhas = []
        for _, row in d["yoy_df"].head(8).iterrows():
            var = row.get("variacao_pct", float("nan"))
            vs = f"{var:+.1f}%" if not pd.isna(var) else "nova"
            linhas.append(
                f"  {row['NATUREZA_APURADA']}: {int(row['atual']):,} atual"
                f" / {int(row['anterior']):,} anterior ({vs})"
            )
        if d_prev_ini and d_prev_fim:
            ref_label = (f"{d_prev_ini.strftime('%d/%m/%Y')} a "
                         f"{d_prev_fim.strftime('%d/%m/%Y')}")
        elif anos and len(anos) >= 2:
            ref_label = f"{anos[-2]} vs {anos[-1]}"
        else:
            ref_label = "ano anterior"
        yoy_str = f"\nComparativo YoY ({ref_label}):\n" + "\n".join(linhas)

    mhd_str = ""
    mhd_f = d.get("mhd_f", pd.DataFrame())
    if not mhd_f.empty and {"FAIXA_HORA", "DIA_SEMANA", "N"}.issubset(mhd_f.columns):
        faixa_tot = mhd_f.groupby("FAIXA_HORA", observed=True)["N"].sum()
        dia_tot   = mhd_f.groupby("DIA_SEMANA", observed=True)["N"].sum()
        pico_f    = faixa_tot.idxmax()
        pico_d    = dia_tot.idxmax()
        pct_f     = faixa_tot[pico_f] / faixa_tot.sum() * 100 if faixa_tot.sum() > 0 else 0
        mhd_str   = (
            f"\nDistribuição temporal: pico na faixa '{pico_f}' ({pct_f:.1f}%),"
            f" dia de maior incidência: '{pico_d}'."
        )

    # Dados extras do gather_full (bairros, tipo local, período, totais anuais)
    extra = d.get("extra", {})
    bairros_str = ""
    top_b = extra.get("top_bairros", pd.DataFrame())
    if not top_b.empty:
        bairros_str = "\nTop 10 bairros:\n" + "\n".join(
            f"  {i+1}. {r['BAIRRO']}: {int(r['N']):,}"
            for i, (_, r) in enumerate(top_b.head(10).iterrows())
        )

    local_str = ""
    top_l = extra.get("top_local", pd.DataFrame())
    if not top_l.empty:
        local_str = "\nTop tipos de local:\n" + "\n".join(
            f"  {r['TIPO_LOCAL']}: {int(r['N']):,}"
            for _, r in top_l.iterrows()
        )

    periodo_dia_str = ""
    top_p = extra.get("top_periodo", pd.DataFrame())
    if not top_p.empty:
        periodo_dia_str = "\nDistribuição por período do dia:\n" + "\n".join(
            f"  {r['PERIODO']}: {int(r['N']):,} ({r['N']/total*100:.1f}%)"
            for _, r in top_p.iterrows()
        ) if total > 0 else ""

    # Totais por ano + alerta de ano parcial
    por_ano_str = ""
    ultimo_mes_por_ano: dict = extra.get("ultimo_mes_por_ano", {})
    pa = extra.get("por_ano", pd.DataFrame())
    if not pa.empty:
        linhas_ano = []
        for _, r in pa.sort_values("ANO_ESTATISTICA").iterrows():
            ano_int = int(r["ANO_ESTATISTICA"])
            ult_mes = ultimo_mes_por_ano.get(ano_int)
            sufixo = f" (dados até mês {ult_mes:02d} — ano parcial)" if ult_mes and ult_mes < 12 else ""
            linhas_ano.append(f"  {ano_int}: {int(r['N']):,} BOs{sufixo}")
        por_ano_str = "\nTotal por ano:\n" + "\n".join(linhas_ano)

    # Tabela completa: todas as naturezas por ano (permite responder perguntas específicas)
    nat_por_ano_str = ""
    npa = extra.get("nat_por_ano", pd.DataFrame())
    if not npa.empty:
        blocos = []
        for ano in sorted(npa["ANO_ESTATISTICA"].unique()):
            ult_mes = ultimo_mes_por_ano.get(int(ano))
            sufixo = f" (até mês {ult_mes:02d})" if ult_mes and ult_mes < 12 else ""
            linhas_n = [f"    {r['NATUREZA_APURADA']}: {int(r['N']):,}"
                        for _, r in npa[npa["ANO_ESTATISTICA"] == ano].iterrows()]
            blocos.append(f"  {int(ano)}{sufixo}:\n" + "\n".join(linhas_n))
        nat_por_ano_str = "\nOcorrências por natureza e ano:\n" + "\n".join(blocos)

    # Seção de celulares subtraídos
    cel = extra.get("cel_stats", {})
    cel_str = ""
    if cel:
        por_ano_furto = cel.get("por_ano_furto", {})
        por_ano_roubo = cel.get("por_ano_roubo", {})
        ult_mes_cel   = cel.get("ultimo_mes", {})
        top_marcas    = cel.get("top_marcas", {})
        anos_cel      = cel.get("anos", [])
        linhas_cel = []
        for ano in anos_cel:
            f_n = int(por_ano_furto.get(ano, 0))
            r_n = int(por_ano_roubo.get(ano, 0))
            ult  = ult_mes_cel.get(ano)
            suf  = f" (até mês {ult:02d} — parcial)" if ult and ult < 12 else ""
            linhas_cel.append(
                f"  {ano}{suf}: {f_n+r_n:,} total  |  furto: {f_n:,}  |  roubo: {r_n:,}"
            )
        marcas_linha = "  " + " · ".join(
            f"{marca}: {int(n):,}" for marca, n in list(top_marcas.items())[:8]
        )
        cel_str = (
            "\nCELULARES SUBTRAÍDOS (fonte: SSP-SP CelularesSubtraidos):\n"
            + "\n".join(linhas_cel)
            + "\nTop marcas:\n" + marcas_linha
        )

    return f"""Você é um analista especializado em segurança pública de São Paulo.
Responda perguntas sobre os dados criminais abaixo de forma objetiva, \
em português, com no máximo 5 parágrafos curtos. Cite números e percentuais \
quando relevante.

IMPORTANTE: quando um ano estiver marcado como "parcial", explique isso ao \
responder comparações. Para perguntas sobre celulares use a seção \
"CELULARES SUBTRAÍDOS" — esses dados têm granularidade própria (furto/roubo, \
marca, mês). Para outros crimes sem subcategoria específica, informe ao \
usuário que estão agrupados em categorias gerais (ex.: "ROUBO - OUTROS").

DADOS DISPONÍVEIS:
Escopo: {escopo}
Período coberto: {periodo_str}
Naturezas disponíveis: {nat_label}
Total de BOs: {total:,}
{por_ano_str}

Todas as naturezas (total geral):
{nat_str}
{nat_por_ano_str}
{yoy_str}
{dp_str}
{bairros_str}
{local_str}
{periodo_dia_str}
{mhd_str}
{cel_str}
"""


def quiz_answer(question: str, d: dict, history: list[dict]) -> str:
    """Responde pergunta livre sobre os dados via Claude → Gemini → fallback."""
    context = _build_quiz_system(d)
    try:
        return _quiz_claude(question, context, history)
    except Exception:
        pass
    try:
        return _quiz_gemini(question, context, history)
    except Exception:
        pass
    return (
        "Configure **ANTHROPIC_API_KEY** (Claude) ou **GOOGLE_API_KEY** "
        "(Gemini — gratuito) para habilitar respostas por IA."
    )


def _quiz_claude(question: str, context: str, history: list[dict]) -> str:
    try:
        import anthropic  # type: ignore
    except ImportError:
        raise RuntimeError("anthropic nao instalado")
    api_key = _get_api_key("ANTHROPIC_API_KEY")
    if not api_key:
        raise RuntimeError("ANTHROPIC_API_KEY nao configurada")

    msgs: list[dict] = []
    for h in history[-10:]:  # até 10 turnos anteriores
        if h["role"] in ("user", "assistant"):
            msgs.append({"role": h["role"], "content": h["content"]})
    msgs.append({"role": "user", "content": question})

    client = anthropic.Anthropic(api_key=api_key)
    resp = client.messages.create(
        model="claude-sonnet-4-6",
        max_tokens=800,
        system=context,
        messages=msgs,
    )
    return resp.content[0].text


def _quiz_gemini(question: str, context: str, history: list[dict]) -> str:
    try:
        from google import genai  # type: ignore
    except ImportError:
        raise RuntimeError("google-genai nao instalado")
    api_key = _get_api_key("GOOGLE_API_KEY")
    if not api_key:
        raise RuntimeError("GOOGLE_API_KEY nao configurada")

    conv = ""
    for h in history[-8:]:
        role = "Usuário" if h["role"] == "user" else "Assistente"
        conv += f"{role}: {h['content']}\n\n"

    prompt = f"{context}\n\n{conv}Pergunta: {question}"
    client = genai.Client(api_key=api_key)
    for _model in ("gemini-2.5-flash-lite", "gemini-2.0-flash", "gemini-2.5-flash"):
        try:
            return client.models.generate_content(model=_model, contents=prompt).text
        except Exception:
            continue
    raise RuntimeError("Nenhum modelo Gemini disponivel")


# ---------------------------------------------------------------------------
# Renderização HTML
# ---------------------------------------------------------------------------

_CSS = """
* { box-sizing: border-box; margin: 0; padding: 0; }
body {
    font-family: 'Segoe UI', Arial, sans-serif;
    background: #F5F7FA;
    color: #1A1A2E;
    font-size: 14px;
}
header {
    background: linear-gradient(to right, #0C2B4E 0%, #1565C0 45%, #5b9bd5 70%, #d0e4f7 88%, #ffffff 100%);
    color: white;
    padding: 0;
    border-bottom: 4px solid #FFC107;
}
.header-inner {
    max-width: 1200px;
    margin: 0 auto;
    padding: 28px 48px 20px;
    display: flex;
    align-items: center;
    justify-content: space-between;
}
.header-text { flex: 1; }
.header-logo-img {
    height: 64px;
    max-width: 180px;
    object-fit: contain;
    filter: drop-shadow(0 2px 4px rgba(0,0,0,0.15));
}
header .brand { font-size: 12px; letter-spacing: 2px; opacity: 0.8; text-transform: uppercase; }
header h1 { font-size: 26px; font-weight: 700; margin: 8px 0 4px; }
header .subtitle { font-size: 15px; opacity: 0.85; margin-bottom: 14px; }
header .meta {
    display: flex; gap: 20px; font-size: 12px; opacity: 0.7;
    flex-wrap: wrap; border-top: 1px solid rgba(255,255,255,0.2); padding-top: 10px;
}
main { max-width: 1200px; margin: 0 auto; padding: 32px 24px; }
section { background: white; border-radius: 8px; padding: 24px; margin-bottom: 24px;
          box-shadow: 0 1px 4px rgba(0,0,0,0.08); }
section h2 {
    font-size: 16px; font-weight: 600; color: #0C2B4E;
    border-left: 4px solid #1565C0; padding-left: 12px; margin-bottom: 20px;
}
.kpi-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 16px; }
.kpi-card {
    background: #F0F4FF; border-radius: 8px; padding: 20px;
    border-top: 3px solid #1565C0;
}
.kpi-title { font-size: 11px; text-transform: uppercase; letter-spacing: 1px;
              color: #666; margin-bottom: 8px; }
.kpi-value { font-size: 28px; font-weight: 700; color: #0C2B4E; }
.kpi-sub { font-size: 12px; color: #888; margin-top: 4px; }
.kpi-card.alert { border-top-color: #E53935; }
.kpi-card.good  { border-top-color: #43A047; }
.kpi-card.alert .kpi-sub { color: #E53935; font-weight: 600; }
.kpi-card.good  .kpi-sub { color: #43A047; font-weight: 600; }
table { width: 100%; border-collapse: collapse; font-size: 13px; }
thead tr { background: #0C2B4E; color: white; }
thead th { padding: 10px 14px; text-align: left; font-weight: 500; }
tbody tr:nth-child(even) { background: #F5F7FA; }
tbody tr:hover { background: #E3F2FD; }
tbody td { padding: 9px 14px; border-bottom: 1px solid #EEE; }
.insights { background: #FFFDE7; border: 1px solid #FFE082; }
.insights h2 { border-left-color: #FFC107; }
.insights-body { font-size: 14px; line-height: 1.75; color: #333; }
.insights-body p { margin-bottom: 14px; }
.insights-body strong { color: #0C2B4E; }
.insights-body em { color: #888; font-style: italic; font-size: 12px; }
footer {
    text-align: center; padding: 24px; font-size: 11px; color: #999;
    border-top: 1px solid #DDD; margin-top: 16px;
}
.chapter-header {
    background: linear-gradient(135deg, #0C2B4E 0%, #1565C0 70%, #1976D2 100%);
    color: white;
    padding: 13px 24px 11px 18px;
    border-radius: 8px 8px 0 0;
    margin: 40px 0 0;
    font-size: 12px;
    font-weight: 700;
    letter-spacing: 2px;
    text-transform: uppercase;
    border-left: 5px solid #FFC107;
    display: flex;
    align-items: center;
    gap: 14px;
}
.chapter-num {
    font-size: 10px;
    opacity: .6;
    font-weight: 400;
    letter-spacing: 1px;
    white-space: nowrap;
    background: rgba(255,255,255,.12);
    padding: 2px 7px;
    border-radius: 4px;
}
.chapter-header + section { border-radius: 0 0 8px 8px; margin-top: 0; }
.chapter-header:first-child { margin-top: 0; }
section h3 {
    font-size: 13px; font-weight: 600; color: #1565C0;
    margin: 18px 0 10px; border-bottom: 1px solid #E3F2FD; padding-bottom: 6px;
}
section h4 {
    font-size: 11px; font-weight: 600; color: #555;
    margin: 14px 0 6px; text-transform: uppercase; letter-spacing: .5px;
}
@media print {
    header { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
    .chapter-header { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
    section { page-break-inside: avoid; }
}
@media (max-width: 768px) { .kpi-grid { grid-template-columns: repeat(2, 1fr); } }
"""


def render_html(f: GlobalFilters, d: dict, figs: dict, insights: str) -> str:
    """Gera o relatório como HTML autocontido com Plotly via CDN."""
    escopo = f"Delegacia {f.dp_des}" if f.dp_cod else "SP-Capital"
    nat_label = ", ".join(f.naturezas) if f.naturezas else "Todas as naturezas"
    gerado_em = datetime.now().strftime("%d/%m/%Y às %H:%M")

    _plotly_included = [False]
    def _fig_html(fig: go.Figure) -> str:
        if not _plotly_included[0]:
            _plotly_included[0] = True
            inc = "cdn"
        else:
            inc = False
        return pio.to_html(fig, full_html=False, include_plotlyjs=inc,
                           config={"displayModeBar": False})

    def _kpi(titulo: str, valor: str, sub: str = "", cls: str = "") -> str:
        sub_html = f'<div class="kpi-sub">{sub}</div>' if sub else ""
        return (
            f'<div class="kpi-card {cls}">'
            f'<div class="kpi-title">{titulo}</div>'
            f'<div class="kpi-value">{valor}</div>{sub_html}</div>'
        )

    delta = d["delta_yoy"]
    delta_cls = "alert" if delta > 0 else ("good" if delta < 0 else "")
    num_nats = len(d["nat_counts"]) if not d["nat_counts"].empty else 0
    total_str = f"{d['total_periodo']:,}".replace(",", ".")
    ult_ano_str = f"{d['total_ultimo_ano']:,}".replace(",", ".")
    delta_str = f"{delta:+.1f}% vs. ano anterior"

    kpis_html = (
        _kpi("Total no Período", total_str)
        + _kpi(f"Total em {d['ultimo_ano']}", ult_ano_str, delta_str, delta_cls)
        + _kpi("Naturezas Distintas", str(num_nats))
        + _kpi("Escopo", escopo)
    )

    sections: list[str] = []

    def _chapter(num: str, title: str) -> str:
        return (
            f'<div class="chapter-header">'
            f'<span class="chapter-num">{num}</span>{title}</div>'
        )

    _hd_keys = sorted(k for k in figs if k.startswith("hora_dia_nat_"))
    # Separa: matrizes gerais (sem sufixo _mAAAAMM) e matrizes mensais (com sufixo)
    _dm_keys_geral = sorted(k for k in figs
                            if k.startswith("hora_dm_nat_") and not re.search(r"_m\d{6}$", k))
    _dm_keys_mensal = sorted(k for k in figs
                             if k.startswith("hora_dm_nat_") and re.search(r"_m\d{6}$", k))
    _calor_keys = sorted(k for k in figs if k.startswith("calor_nat_"))
    _gauge_keys = sorted(k for k in figs if k.startswith("gauge_yoy_"))

    # ── Capítulo 1 — Resumo Executivo (Home) ────────────────────────────────
    sections.append(_chapter("CAP. 1", "Resumo Executivo"))
    sections.append(
        f'<section><h2>Indicadores Principais</h2>'
        f'<div class="kpi-grid">{kpis_html}</div></section>'
    )

    # ── Capítulo 2 — Séries Temporais ────────────────────────────────────────
    sections.append(_chapter("CAP. 2", "Séries Temporais"))

    # Evolução mensal — linha com marcadores (Top indicadores)
    if "evolucao_mensal" in figs:
        sections.append(
            f'<section><h2>Evolução Mensal — Top indicadores</h2>'
            f'{_fig_html(figs["evolucao_mensal"])}</section>'
        )

    # Decomposição STL
    if "stl_decomp" in figs:
        sections.append(
            f'<section><h2>Decomposição STL</h2>'
            f'{_fig_html(figs["stl_decomp"])}</section>'
        )

    # Matriz hora×dia geral
    if "matriz" in figs:
        sections.append(
            f'<section><h2>Matriz Hora × Dia</h2>'
            f'{_fig_html(figs["matriz"])}</section>'
        )
    # Matrizes hora×dia por indicador
    if _hd_keys:
        block = '<section><h2>Matriz Hora × Dia — por Indicador</h2>'
        for k in _hd_keys:
            nat_t = figs[k].layout.title.text or ""
            nat_name = nat_t.split("—")[-1].strip() if "—" in nat_t else nat_t
            block += f'<h3>{nat_name}</h3>{_fig_html(figs[k])}'
        sections.append(block + '</section>')

    # Matriz dia do mês geral
    if "matriz_dia_mes" in figs:
        sections.append(
            f'<section><h2>Matriz Dia × Mês</h2>'
            f'{_fig_html(figs["matriz_dia_mes"])}</section>'
        )
    # Matrizes dia do mês — por indicador (geral + uma por mês)
    # Agrupa chaves por slug de natureza para renderizar juntas
    _dm_slugs = dict()
    for k in _dm_keys_geral:
        slug = k[len("hora_dm_nat_"):]
        _dm_slugs.setdefault(slug, {"geral": None, "mensal": []})["geral"] = k
    for k in _dm_keys_mensal:
        # key format: hora_dm_nat_{slug}_m{YYYYMM}
        m = re.match(r"hora_dm_nat_(.+)_m(\d{6})$", k)
        if m:
            slug, _ym = m.group(1), m.group(2)
            _dm_slugs.setdefault(slug, {"geral": None, "mensal": []})["mensal"].append(k)
    for slug, grp in _dm_slugs.items():
        block = f'<section><h2>Matriz Dia × Mês — por Indicador</h2>'
        if grp["geral"]:
            nat_t = figs[grp["geral"]].layout.title.text or ""
            nat_name = nat_t.split("—")[1].split("(")[0].strip() if "—" in nat_t else nat_t
            block += f'<h3>{nat_name} · Período completo</h3>{_fig_html(figs[grp["geral"]])}'
        for k_m in sorted(grp["mensal"]):
            nat_t = figs[k_m].layout.title.text or ""
            label = nat_t.split("·")[-1].strip() if "·" in nat_t else nat_t
            block += f'<h3>{label}</h3>{_fig_html(figs[k_m])}'
        sections.append(block + '</section>')

    # ── Capítulo 3 — O Quê? (Quid) ───────────────────────────────────────────
    sections.append(_chapter("CAP. 3", "O Quê? (Quid) — Indicadores Criminais"))

    # Gauges YoY por natureza
    if _gauge_keys:
        block = '<section><h2>Variação % vs. Mesmo Período do Ano Anterior (YoY)</h2>'
        # Render gauges in a flex row — 3 per visual row
        block += '<div style="display:flex;flex-wrap:wrap;gap:8px;align-items:stretch;">'
        for k in _gauge_keys:
            block += f'<div style="flex:1 1 300px;min-width:280px;max-width:400px;height:260px;">{_fig_html(figs[k])}</div>'
        block += '</div></section>'
        sections.append(block)

    # Evolução mensal por natureza (stacked bar)
    if "serie_overview" in figs:
        sections.append(
            f'<section><h2>Evolução Mensal por Natureza</h2>'
            f'{_fig_html(figs["serie_overview"])}</section>'
        )

    # Comparativo Anual
    if "evol_anual" in figs:
        sections.append(
            f'<section><h2>Comparativo Anual</h2>'
            f'{_fig_html(figs["evol_anual"])}</section>'
        )

    # Ranking Top 20 Indicadores
    if "top_naturezas" in figs:
        sections.append(
            f'<section><h2>Ranking Top 20 Indicadores</h2>'
            f'{_fig_html(figs["top_naturezas"])}</section>'
        )

    # ── Capítulo 4 — Quando? ─────────────────────────────────────────────────
    sections.append(_chapter("CAP. 4", "Quando? (Quando) — Padrão Temporal"))

    for key, titulo in [
        ("quando_periodo",    "Período do Dia"),
        ("quando_dia_semana", "Dia da Semana"),
    ]:
        if key in figs:
            sections.append(f'<section><h2>{titulo}</h2>{_fig_html(figs[key])}</section>')

    # ── Capítulo 5 — Onde? (Ubi) ──────────────────────────────────────────────
    sections.append(_chapter("CAP. 5", "Onde? (Ubi) — Tipo de Local"))

    # Via Pública KPI
    if d.get("total_subtraidos", 0) > 0:
        n_vp = d.get("n_via_publica", 0)
        total_sub = d.get("total_subtraidos", 1)
        pct_vp = n_vp / total_sub * 100
        outros_sub = total_sub - n_vp
        _vp_nota = " <small style='opacity:.6;font-weight:400'>(universo total de subtraídos — sem filtro de natureza)</small>" if f.naturezas else ""
        sections.append(
            f'<section><h2>Via Pública (destaque){_vp_nota}</h2>'
            '<div class="kpi-grid">'
            + _kpi("Via Pública", f"{n_vp:,}".replace(",", "."), "subtraídos em Via Pública")
            + _kpi("% do Total Subtraídos", f"{pct_vp:.1f}%", "proporção em Via Pública")
            + _kpi("Demais Locais", f"{outros_sub:,}".replace(",", "."), "subtraídos em outros locais")
            + _kpi("Total Subtraídos", f"{total_sub:,}".replace(",", "."), "celulares + veículos + objetos")
            + '</div></section>'
        )

    for key, titulo in [
        ("onde_tipo_local",         "Tipo de Local (exceto Via Pública)"),
        ("onde_local_periodo_heat", "Local × Período do Dia"),
    ]:
        if key in figs:
            sections.append(f'<section><h2>{titulo}</h2>{_fig_html(figs[key])}</section>')

    # ── Capítulo 6 — Como? (Quomodo) ─────────────────────────────────────────
    sections.append(_chapter("CAP. 6", "Como? (Quomodo) — Conduta Criminal"))

    for key, titulo in [
        ("como_conduta",          "Conduta Criminal (exceto 'Outros')"),
        ("como_conduta_nat_heat", "Conduta × Natureza Criminal"),
    ]:
        if key in figs:
            sections.append(f'<section><h2>{titulo}</h2>{_fig_html(figs[key])}</section>')

    # ── Capítulo 7 — Rankings ─────────────────────────────────────────────────
    sections.append(_chapter("CAP. 7", "Rankings"))

    for key, titulo in [
        ("ranking_dp",         "Ranking por Delegacia (DP)"),
        ("yoy",                "Comparação Ano Anterior (YoY) — Top 10"),
        ("logradouro_ranking", "Ranking de Logradouros — Top 20"),
    ]:
        if key in figs:
            sections.append(f'<section><h2>{titulo}</h2>{_fig_html(figs[key])}</section>')

    # ── Capítulo 8 — Mapas (após todos os KPIs e gráficos) ───────────────────
    sections.append(_chapter("CAP. 8", "Mapas — Densidade Geoespacial"))

    # Agrupa todos os mapas e renderiza 2 por linha (cada um ocupa metade da largura)
    _map_items: list[tuple[str, str]] = []  # (titulo, html)
    if "mapa_calor" in figs:
        _map_items.append(("Mapa de Calor — Densidade Geral", _fig_html(figs["mapa_calor"])))
    for k in _calor_keys:
        nat_t = figs[k].layout.title.text or ""
        nat_name = nat_t.split("—")[1].strip() if "—" in nat_t else nat_t
        _map_items.append((f"Mapa de Calor — {nat_name}", _fig_html(figs[k])))

    if _map_items:
        # Dois mapas por linha em grid de 2 colunas
        _map_rows = [_map_items[i:i+2] for i in range(0, len(_map_items), 2)]
        for row in _map_rows:
            row_html = '<section><div style="display:grid;grid-template-columns:1fr 1fr;gap:16px;">'
            for titulo, mhtml in row:
                row_html += f'<div><h2 style="font-size:13px;margin-bottom:8px;">{titulo}</h2>{mhtml}</div>'
            row_html += '</div></section>'
            sections.append(row_html)

    # ── Capítulo 9 — Síntese e Análise ───────────────────────────────────────
    sections.append(_chapter("CAP. 9", "Síntese e Análise"))

    # Tabela top naturezas
    if not d["nat_counts"].empty and d["total_periodo"] > 0:
        rows = "".join(
            f'<tr><td>{i+1}</td><td>{r["NATUREZA_APURADA"]}</td>'
            f'<td style="text-align:right">{int(r["N"]):,}</td>'
            f'<td style="text-align:right">{r["N"]/d["total_periodo"]*100:.1f}%</td></tr>'
            for i, (_, r) in enumerate(d["nat_counts"].head(20).iterrows())
        ).replace(",", ".")
        sections.append(
            '<section><h2>Top 20 Naturezas — Tabela Resumo</h2>'
            '<table><thead><tr><th>#</th><th>Natureza</th>'
            '<th>Ocorrências</th><th>% do Total</th></tr></thead>'
            f'<tbody>{rows}</tbody></table></section>'
        )

    # Insights analíticos
    insights_clean = re.sub(r'\*\*(.+?)\*\*', r'<strong>\1</strong>', insights)
    insights_clean = re.sub(r'\*(.+?)\*', r'<em>\1</em>', insights_clean)
    insights_clean = insights_clean.replace("\n\n", "</p><p>").replace("\n", "<br>")
    sections.append(
        '<section class="insights"><h2>Insights Analíticos</h2>'
        f'<div class="insights-body"><p>{insights_clean}</p></div></section>'
    )

    sections_html = "\n".join(sections)

    logo_b64 = _logo_b64()
    logo_html = (
        f'<img src="data:image/png;base64,{logo_b64}" class="header-logo-img" alt="InsightGeoLab">'
        if logo_b64 else ""
    )

    return f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>Relatório Criminal — {escopo} · {f.data_ini.strftime('%m/%Y')}</title>
<style>{_CSS}</style>
</head>
<body>
<header>
  <div class="header-inner">
    <div class="header-text">
      <div class="brand">InsightGeoLab AI · Portal de Análise Criminal</div>
      <h1>Relatório de Análise Criminal</h1>
      <div class="subtitle">{escopo}</div>
      <div class="meta">
        <span>📅 Período: {f.data_ini.strftime('%d/%m/%Y')} a {f.data_fim.strftime('%d/%m/%Y')}</span>
        <span>🔍 Naturezas: {nat_label}</span>
        <span>🕐 Gerado em: {gerado_em}</span>
      </div>
    </div>
    <div>{logo_html}</div>
  </div>
</header>
<main>{sections_html}</main>
<footer>
  <p>Fonte dos dados: SSP-SP · IBGE · Portal de Análise Criminal — InsightGeoLab AI &copy; 2026</p>
  <p>Este relatório é de uso interno. As visualizações interativas requerem conexão com a internet (Plotly CDN).</p>
</footer>
</body>
</html>"""


# ===========================================================================
# Geração de PDF (requer kaleido + fpdf2)
# ===========================================================================

_BLUE   = (12,  43,  78)
_ACCENT = (21, 101, 192)
_GOLD   = (255, 193,   7)
_LIGHT  = (240, 244, 255)
_WHITE  = (255, 255, 255)
_BODY   = (40,  40,  60)
_GREY   = (150, 150, 150)

# Dimensões (px) para exportar cada figura via kaleido.
_FIG_DIMS: dict[str, tuple[int, int]] = {
    "serie_overview":           (1400, 520),
    "evol_anual":               (1100, 400),
    "top_naturezas":            (1100, 500),
    "yoy":                      (1100, 500),
    "ranking_dp":               (1100, 460),
    "mapa_calor":               (1100, 900),
    "matriz":                   (1000, 360),
    "quando_periodo":           (1100, 360),
    "quando_dia_semana":        (1100, 360),
    "onde_tipo_local":          (1100, 480),
    "onde_local_periodo_heat":  (1100, 460),
    "como_conduta":             (1100, 480),
    "como_conduta_nat_heat":    (1100, 440),
    "logradouro_ranking":       (1100, 620),
    "matriz_dia_mes":           (1300, 350),
}


def _safe_pdf_text(text: str) -> str:
    """Garante compatibilidade com latin-1 (fonte Helvetica do fpdf2).

    Substitui os caracteres fora do range latin-1 mais comuns por equivalentes
    ASCII antes de escrever qualquer texto no PDF. Acentos portugueses
    (é, ã, ç, à etc.) são latin-1 e passam intactos.
    """
    _subs = {
        '–': '-',    # en dash  –
        '—': '-',    # em dash  —
        '→': '->',   # seta     →
        '←': '<-',   # seta     ←
        '‘': "'",    # aspas    '
        '’': "'",    # aspas    '
        '“': '"',    # aspas    "
        '”': '"',    # aspas    "
        '…': '...',  # reticências …
    }
    for orig, sub in _subs.items():
        text = text.replace(orig, sub)
    # Descarta qualquer outro char fora de latin-1 (emojis, etc.)
    return text.encode('latin-1', errors='ignore').decode('latin-1')


def _strip_md(text: str) -> str:
    """Remove marcações markdown; substitui **bold** por MAIÚSCULAS; sanitiza para latin-1."""
    text = re.sub(r'\*\*(.+?)\*\*', lambda m: m.group(1).upper(), text)
    text = re.sub(r'\*(.+?)\*', r'\1', text)
    text = re.sub(r'_(.+?)_', r'\1', text)   # _itálico_ → texto sem sublinhado
    text = text.lstrip('_').rstrip('_')       # underscores soltos nas bordas
    return _safe_pdf_text(text)


def _figs_to_png(figs: dict) -> dict[str, bytes]:
    """Converte cada figura Plotly em bytes PNG via kaleido."""
    import plotly.io as pio
    out: dict[str, bytes] = {}
    for key, fig in figs.items():
        w, h = _FIG_DIMS.get(key, (1100, 460))
        try:
            out[key] = pio.to_image(fig, format="png", width=w, height=h, scale=1.5)
        except Exception:
            pass
    return out


def _pdf_header_bar(pdf, escopo: str, periodo: str) -> None:
    """Barra de cabeçalho com gradiente simulado (azul→branco) + logo."""
    # Gradiente: 20 faixas de #0C2B4E (esq) até branco (dir)
    steps = 20
    for i in range(steps):
        t = i / (steps - 1)
        r = int(_BLUE[0] + (_WHITE[0] - _BLUE[0]) * t)
        g = int(_BLUE[1] + (_WHITE[1] - _BLUE[1]) * t)
        b = int(_BLUE[2] + (_WHITE[2] - _BLUE[2]) * t)
        x = 210.0 * i / steps
        w = 210.0 / steps + 0.5
        pdf.set_fill_color(r, g, b)
        pdf.rect(x, 0, w, 38, style="F")

    # Barra dourada na base
    pdf.set_fill_color(*_GOLD)
    pdf.rect(0, 36, 210, 2, style="F")

    # Logo: aspect ratio preservado — somente h= (FPDF calcula w automaticamente)
    logo_x = 157.0
    if _LOGO_PATH.exists():
        try:
            from PIL import Image as _PILImg
            _lw, _lh = _PILImg.open(str(_LOGO_PATH)).size
            logo_h = 27.0
            logo_w = logo_h * _lw / _lh        # largura natural (sem distorção)
            if logo_w > 52.0:                  # muito largo: escala proporcional
                logo_h = 52.0 * _lh / _lw
                logo_w = 52.0
            logo_x = 210.0 - 8.0 - logo_w     # alinhado à direita, 8mm de margem
            pdf.image(str(_LOGO_PATH), x=logo_x, y=5, h=logo_h)   # sem w= → ratio ok
        except Exception:
            pass

    # Texto (lado esquerdo) — largura limitada para não colidir com a logo
    text_w = logo_x - 15 - 4          # 4mm de folga antes da logo
    pdf.set_text_color(*_WHITE)
    pdf.set_font("Helvetica", "B", 18)
    pdf.set_xy(15, 8)
    pdf.cell(text_w, 10, "Relatorio de Analise Criminal", ln=True)

    pdf.set_font("Helvetica", "", 11)
    pdf.set_xy(15, 20)
    pdf.cell(text_w, 6, escopo, ln=True)

    pdf.set_font("Helvetica", "I", 9)
    pdf.set_text_color(*_GOLD)
    pdf.set_xy(15, 28)
    pdf.cell(text_w, 6, f"InsightGeoLab AI  |  {periodo}", ln=True)

    pdf.set_text_color(*_BODY)
    pdf.set_y(46)


def _pdf_section_title(pdf, title: str, min_remaining: float = 60.0) -> None:
    """Título de seção com borda esquerda azul.

    Quebra de página se restar menos de ``min_remaining`` mm — garante que
    o título nunca fique na última linha de uma página separado do gráfico.
    """
    if pdf.get_y() > 297 - 15 - min_remaining:
        pdf.add_page()
    pdf.set_fill_color(*_ACCENT)
    pdf.rect(15, pdf.get_y(), 3, 7, style="F")
    pdf.set_font("Helvetica", "B", 11)
    pdf.set_text_color(*_BLUE)
    pdf.set_xy(20, pdf.get_y())
    pdf.cell(0, 7, title, ln=True)
    pdf.set_text_color(*_BODY)
    pdf.ln(2)


def _pdf_kpi_row(pdf, items: list[tuple[str, str, str]], delta: float) -> None:
    """4 cartões KPI em linha."""
    card_w = 42.5
    x0 = 15.0
    y0 = pdf.get_y()
    card_h = 22.0

    for i, (titulo, valor, sub) in enumerate(items):
        x = x0 + i * (card_w + 1)
        # Borda superior colorida
        border_col = _ACCENT
        if i == 1:
            border_col = (227, 57, 53) if delta > 0 else ((67, 160, 71) if delta < 0 else _ACCENT)
        pdf.set_fill_color(*border_col)
        pdf.rect(x, y0, card_w, 2, style="F")
        # Fundo card
        pdf.set_fill_color(*_LIGHT)
        pdf.rect(x, y0 + 2, card_w, card_h - 2, style="F")
        # Título
        pdf.set_font("Helvetica", "", 7)
        pdf.set_text_color(*_GREY)
        pdf.set_xy(x + 2, y0 + 4)
        pdf.cell(card_w - 4, 4, titulo.upper(), ln=True)
        # Valor
        pdf.set_font("Helvetica", "B", 14)
        pdf.set_text_color(*_BLUE)
        pdf.set_xy(x + 2, y0 + 9)
        pdf.cell(card_w - 4, 7, str(valor), ln=True)
        # Sub — delta card (i==1) herda a cor da borda
        if sub:
            pdf.set_font("Helvetica", "", 7)
            sub_col = border_col if i == 1 and border_col != _ACCENT else _GREY
            pdf.set_text_color(*sub_col)
            pdf.set_xy(x + 2, y0 + 17)
            pdf.cell(card_w - 4, 4, str(sub), ln=True)

    pdf.set_text_color(*_BODY)
    pdf.set_y(y0 + card_h + 4)


def _pdf_add_chart(pdf, png_bytes: bytes) -> None:
    """Insere imagem PNG centralizada, com quebra de página automática."""
    import io
    # Estima altura da imagem em mm (w=180mm, proporcional)
    from PIL import Image as PILImage
    img = PILImage.open(io.BytesIO(png_bytes))
    w_px, h_px = img.size
    img_h_mm = 180.0 * h_px / w_px

    if pdf.get_y() + img_h_mm > 275:
        pdf.add_page()

    pdf.image(io.BytesIO(png_bytes), x=15, y=pdf.get_y(), w=180)
    pdf.set_y(pdf.get_y() + img_h_mm + 4)


def _pdf_table(
    pdf,
    headers: list[str],
    col_widths: list[float],
    rows: list[list[str]],
    row_height: float = 6.5,
) -> None:
    """Tabela simples com cabeçalho azul e linhas alternadas."""
    # Cabeçalho
    pdf.set_fill_color(*_BLUE)
    pdf.set_text_color(*_WHITE)
    pdf.set_font("Helvetica", "B", 8)
    for header, cw in zip(headers, col_widths):
        pdf.cell(cw, 8, header, border=0, fill=True, align="L")
    pdf.ln()

    pdf.set_text_color(*_BODY)
    pdf.set_font("Helvetica", "", 8)
    for i, row in enumerate(rows):
        if pdf.get_y() > 275:
            pdf.add_page()
            # Repete cabeçalho após quebra
            pdf.set_fill_color(*_BLUE)
            pdf.set_text_color(*_WHITE)
            pdf.set_font("Helvetica", "B", 8)
            for header, cw in zip(headers, col_widths):
                pdf.cell(cw, 8, header, border=0, fill=True, align="L")
            pdf.ln()
            pdf.set_text_color(*_BODY)
            pdf.set_font("Helvetica", "", 8)

        fill = i % 2 == 1
        if fill:
            pdf.set_fill_color(245, 247, 250)
        for j, (cell, cw) in enumerate(zip(row, col_widths)):
            align = "R" if j >= len(headers) - 2 else "L"
            pdf.cell(cw, row_height, str(cell), border=0, fill=fill, align=align)
        pdf.ln()
    pdf.ln(2)


def _pdf_insights(pdf, text: str) -> None:
    """Seção de insights com fundo amarelo claro.

    Usa ``fill=True`` no ``multi_cell`` para que o fundo seja desenhado
    linha-a-linha junto com o texto, evitando a necessidade de re-renderizar
    o conteúdo por cima de um rect desenhado depois.
    """
    clean = _strip_md(text)
    paragraphs = [p.strip() for p in clean.split("\n\n") if p.strip()]

    if pdf.get_y() > 240:
        pdf.add_page()

    x0 = 15

    # Barra dourada lateral + título — desenhados antes do texto
    y_title = pdf.get_y()
    pdf.set_fill_color(*_GOLD)
    pdf.rect(x0, y_title, 3, 8, style="F")
    pdf.set_font("Helvetica", "B", 11)
    pdf.set_text_color(*_BLUE)
    pdf.set_xy(x0 + 5, y_title)
    pdf.cell(0, 8, "Insights Analiticos", ln=True)
    pdf.set_text_color(*_BODY)
    pdf.ln(3)

    # Parágrafos — fundo amarelo via fill=True no multi_cell (texto único)
    for para in paragraphs:
        if pdf.get_y() > 270:
            pdf.add_page()
        if para.startswith("Nota:") or para.startswith("Nota "):
            pdf.set_font("Helvetica", "I", 8)
            pdf.set_text_color(*_GREY)
            pdf.set_fill_color(255, 255, 255)
        else:
            pdf.set_font("Helvetica", "", 9)
            pdf.set_text_color(*_BODY)
            pdf.set_fill_color(255, 253, 231)
        pdf.set_x(x0 + 5)
        pdf.multi_cell(172, 5, para, border=0, align="J", fill=True)
        pdf.ln(2)

    pdf.set_text_color(*_BODY)
    pdf.ln(3)


def _pdf_chapter_header(pdf, num: str, title: str) -> None:
    """Faixa de capítulo — fundo azul escuro com número e título em branco."""
    # Garante que o banner começa próximo ao topo de uma nova página quando
    # já passamos de 2/3 da página anterior.
    if pdf.get_y() > 200:
        pdf.add_page()
    y = pdf.get_y()
    # Retângulo de fundo
    pdf.set_fill_color(*_BLUE)
    pdf.rect(15, y, 180, 12, style="F")
    # Faixa dourada na base do banner
    pdf.set_fill_color(*_GOLD)
    pdf.rect(15, y + 12, 180, 1.5, style="F")
    # Número do capítulo (à esquerda, tom dourado)
    pdf.set_font("Helvetica", "", 7)
    pdf.set_text_color(*_GOLD)
    pdf.set_xy(18, y + 2)
    pdf.cell(28, 4, num.upper())
    # Título do capítulo (branco, bold)
    pdf.set_font("Helvetica", "B", 11)
    pdf.set_text_color(*_WHITE)
    pdf.set_xy(46, y + 3)
    pdf.cell(140, 6, _safe_pdf_text(title))
    pdf.set_text_color(*_BODY)
    pdf.set_y(y + 16)
    pdf.ln(2)


def render_pdf(
    f: GlobalFilters,
    d: dict,
    figs: dict,
    insights: str,
    on_progress=None,
) -> bytes:
    """Gera PDF completo. Requer kaleido e fpdf2.

    ``on_progress(step, total, label)`` é chamado a cada etapa se fornecido.
    """
    try:
        from fpdf import FPDF
        from PIL import Image  # noqa: F401 — verifica se Pillow está disponível
    except ImportError as e:
        raise RuntimeError(f"Dependência ausente para PDF: {e}. Execute: pip install fpdf2 Pillow kaleido") from e

    escopo = _safe_pdf_text(
        f"Delegacia {f.dp_des}" if f.dp_cod else "SP-Capital (Cidade de Sao Paulo)"
    )
    periodo = f"{f.data_ini.strftime('%d/%m/%Y')} a {f.data_fim.strftime('%d/%m/%Y')}"
    nat_label = _safe_pdf_text(
        ", ".join(f.naturezas[:3]) + ("..." if len(f.naturezas) > 3 else "") if f.naturezas else "Todas"
    )

    total_steps = len(figs) + 3
    step = 0

    def _progress(label: str) -> None:
        nonlocal step
        step += 1
        if on_progress:
            on_progress(step, total_steps, label)

    # 1. Exporta figuras como PNG
    _progress("Exportando gráficos...")
    import io
    import plotly.io as pio

    # Ordem segue a estrutura de capítulos do HTML:
    # Cap1-Resumo, Cap2-Séries, Cap3-Matrizes, Cap4-Epitâmetro, Cap5-Rankings,
    # Cap6-Por indicador (hora_dia + hora_dm + calor), Cap7-Síntese (tabela/insights)
    _hd_nat_keys = sorted(k for k in figs if k.startswith("hora_dia_nat_"))
    _dm_nat_keys = sorted(k for k in figs if k.startswith("hora_dm_nat_"))
    _cal_nat_keys = sorted(k for k in figs if k.startswith("calor_nat_"))

    # Ordem de capítulos:
    # CAP.1 Resumo | CAP.2 Séries | CAP.3 Matrizes (gerais + por indicador)
    # CAP.4 Epitâmetro | CAP.5 Rankings | CAP.6 Mapa de Calor por Indicador
    fig_order = (
        ["mapa_calor",
         "serie_overview", "evol_anual", "top_naturezas", "yoy",
         "matriz", "matriz_dia_mes"]
        + _hd_nat_keys
        + _dm_nat_keys
        + ["quando_periodo", "quando_dia_semana",
           "onde_tipo_local", "onde_local_periodo_heat",
           "como_conduta", "como_conduta_nat_heat",
           "ranking_dp", "logradouro_ranking"]
        + _cal_nat_keys
    )

    total_steps = len(fig_order) + 3

    fig_pngs: dict[str, bytes] = {}
    _kaleido_err: str = ""
    for key in fig_order:
        if key not in figs:
            continue
        is_calor = key == "mapa_calor" or key.startswith("calor_nat_")
        w, h = _FIG_DIMS.get(key, (1100, 900) if is_calor else (1100, 460))
        fig_to_export = figs[key]
        try:
            fig_pngs[key] = pio.to_image(fig_to_export, format="png", width=w, height=h, scale=1.5)
        except Exception as _exc:
            if not _kaleido_err:
                _kaleido_err = str(_exc)
            if is_calor:
                try:
                    fig2 = go.Figure(fig_to_export)
                    fig2.update_layout(mapbox_style="white-bg")
                    fig_pngs[key] = pio.to_image(fig2, format="png", width=w, height=h, scale=1.5)
                except Exception:
                    pass
        _progress(f"Gráfico: {key}")

    _expected_keys = [k for k in fig_order if k in figs]
    if _expected_keys and not fig_pngs:
        raise RuntimeError(
            f"Falha ao exportar gráficos via kaleido ({len(_expected_keys)} figuras): "
            f"{_kaleido_err}. "
            "Verifique se o Chrome está instalado e atualizado, ou tente executar "
            "`choreo_get_chrome` no terminal e reiniciar o Streamlit."
        )

    # 2. Monta PDF
    _progress("Compondo PDF...")

    class _PDF(FPDF):
        def header(self):
            if self.page_no() > 1:
                self.set_fill_color(*_BLUE)
                self.rect(0, 0, 210, 7, style="F")
                self.set_font("Helvetica", "I", 6.5)
                self.set_text_color(*_WHITE)
                self.set_xy(10, 1)
                self.cell(140, 5, f"Portal de Analise Criminal · {escopo} · {periodo}")
                self.set_xy(155, 1)
                self.cell(50, 5, "InsightGeoLab AI", align="R")
                self.set_text_color(*_BODY)
                self.set_y(12)

        def footer(self):
            self.set_y(-11)
            self.set_font("Helvetica", "I", 7)
            self.set_text_color(*_GREY)
            self.cell(0, 5,
                f"Fonte: SSP-SP · IBGE · Gerado em {datetime.now().strftime('%d/%m/%Y %H:%M')}  |  Pag. {self.page_no()}",
                align="C",
            )

    pdf = _PDF(orientation="P", unit="mm", format="A4")
    pdf.set_margins(15, 15, 15)
    pdf.set_auto_page_break(auto=True, margin=15)
    pdf.add_page()

    # Capa
    _pdf_header_bar(pdf, escopo, periodo)

    # Metadados
    pdf.set_font("Helvetica", "", 8.5)
    pdf.set_text_color(*_GREY)
    pdf.set_x(15)
    pdf.cell(0, 5, f"Naturezas filtradas: {nat_label}  |  Gerado em: {datetime.now().strftime('%d/%m/%Y às %H:%M')}", ln=True)
    pdf.ln(4)

    # KPIs
    _pdf_section_title(pdf, "Indicadores Principais")
    delta = d["delta_yoy"]
    total_str = f"{d['total_periodo']:,}".replace(",", ".")
    ult_ano_str = f"{d['total_ultimo_ano']:,}".replace(",", ".")
    delta_str = f"{delta:+.1f}% vs. ano ant."
    num_nats = str(len(d["nat_counts"])) if not d["nat_counts"].empty else "0"

    _escopo_short = f"DP {f.dp_cod}" if f.dp_cod else "SP-Capital"
    _escopo_sub   = escopo[:50] if len(escopo) > len(_escopo_short) else ""
    _pdf_kpi_row(pdf, [
        ("Total no Periodo",         total_str,    ""),
        (f"Total em {d['ultimo_ano']}", ult_ano_str, delta_str),
        ("Naturezas Distintas",      num_nats,     ""),
        ("Escopo",                   _escopo_short, _escopo_sub),
    ], delta=delta)

    # Gráficos
    chart_titles = {
        "mapa_calor":               "Mapa de Calor (Hotspot) - Densidade de Ocorrencias",
        "serie_overview":           "Tendencia e Evolucao Mensal por Natureza",
        "evol_anual":               "Comparativo Anual por Natureza",
        "top_naturezas":            "Ranking - Top 20 Naturezas Criminais",
        "yoy":                      "Comparacao com o Mesmo Periodo do Ano Anterior",
        "matriz":                   "Dia da Semana x Faixa Horaria - Geral",
        "matriz_dia_mes":           "Dia do Mes x Faixa Horaria - Geral",
        "quando_periodo":           "Quando? - Periodo do Dia",
        "quando_dia_semana":        "Quando? - Dia da Semana",
        "onde_tipo_local":          "Onde? - Tipo de Local (exceto Via Publica)",
        "onde_local_periodo_heat":  "Onde? - Local x Periodo do Dia",
        "como_conduta":             "Como? - Conduta Criminal (exceto Outros)",
        "como_conduta_nat_heat":    "Como? - Conduta x Natureza Criminal",
        "ranking_dp":               "Ranking por Delegacia (DP)",
        "logradouro_ranking":       "Ranking de Logradouros - Top 20",
    }
    for key in _hd_nat_keys + _dm_nat_keys + _cal_nat_keys:
        if key in figs:
            raw = figs[key].layout.title.text or key
            chart_titles[key] = _safe_pdf_text(raw)

    # Mapa de capítulos: chave → (num, titulo) do capítulo que o precede
    # hora_dia_nat_* e hora_dm_nat_* pertencem ao CAP.3 (sem novo banner de capítulo)
    _chapter_breaks: dict[str, tuple[str, str]] = {
        "mapa_calor":      ("CAP. 1", "Resumo Executivo"),
        "serie_overview":  ("CAP. 2", "Series Temporais"),
        "matriz":          ("CAP. 3", "Matrizes Temporais"),
        "quando_periodo":  ("CAP. 4", "Epitametro de Quintiliano"),
        "ranking_dp":      ("CAP. 5", "Rankings Geograficos"),
    }
    # CAP. 6 — mapa de calor por indicador (aparece após Rankings)
    if _cal_nat_keys:
        _chapter_breaks[_cal_nat_keys[0]] = ("CAP. 6", "Analise por Indicador - Mapa de Calor")

    _current_section: str | None = None
    for key in fig_order:
        if key not in fig_pngs:
            continue
        is_calor_key = key == "mapa_calor" or key.startswith("calor_nat_")

        # Insere banner de capítulo quando a chave marca início de novo capítulo
        if key in _chapter_breaks:
            _num, _cap_title = _chapter_breaks[key]
            if _current_section != _cap_title:
                _current_section = _cap_title
                if is_calor_key and key == "mapa_calor":
                    pdf.add_page()  # mapa geral sempre em página própria
                _pdf_chapter_header(pdf, _num, _cap_title)

        # Subcabeçalho de natureza para figuras per-indicador
        if "_nat_" in key:
            slug = key.split("_nat_")[1]
            raw_t = figs[key].layout.title.text or ""
            nat_titulo = raw_t.split("—")[-1].strip() if "—" in raw_t else raw_t
            if nat_titulo:
                # Usa a altura real da figura para garantir que título e imagem
                # fiquem na mesma página (evita imagem órfã na página seguinte)
                _fw, _fh = _FIG_DIMS.get(key, (1100, 900) if is_calor_key else (1100, 460))
                est_mm = 180.0 * _fh / _fw
                _pdf_section_title(pdf, _safe_pdf_text(nat_titulo),
                                   min_remaining=min(est_mm + 16, 220))
        else:
            _fw, _fh = _FIG_DIMS.get(key, (1100, 460))
            est_mm = 180.0 * _fh / _fw
            _pdf_section_title(
                pdf, chart_titles.get(key, key),
                min_remaining=min(est_mm + 16, 220),
            )
        _pdf_add_chart(pdf, fig_pngs[key])

    # ── Cap 7 — Síntese ──────────────────────────────────────────────────────
    pdf.add_page()
    _pdf_chapter_header(pdf, "CAP. 7", "Sintese")

    # KPI Via Pública (se disponível)
    if d.get("total_subtraidos", 0) > 0:
        n_vp = d.get("n_via_publica", 0)
        total_sub = d.get("total_subtraidos", 1)
        pct_vp = n_vp / total_sub * 100
        _f = d.get("filtros")
        _vp_nota = " (universo total de subtraidos, sem filtro de natureza)" if (_f and _f.naturezas) else ""
        _pdf_section_title(pdf, f"Onde? - Via Publica (destaque){_vp_nota}")
        _pdf_kpi_row(pdf, [
            ("Via Publica",             f"{n_vp:,}".replace(",", "."), "subtraidos em Via Publica"),
            ("% do Total Subtraidos",   f"{pct_vp:.1f}%",             "proporcao Via Publica"),
            ("Demais Locais",           f"{int(total_sub - n_vp):,}".replace(",", "."), "outros locais"),
            ("Total Subtraidos",        f"{total_sub:,}".replace(",", "."), "cel. + veic. + obj."),
        ], delta=0)

    # Tabela top naturezas
    if not d["nat_counts"].empty and d["total_periodo"] > 0:
        _pdf_section_title(pdf, "Tabela de Naturezas Criminais - Top 20")
        headers = ["#", "Natureza", "Ocorrencias", "% do Total"]
        col_widths = [10.0, 110.0, 34.0, 26.0]
        rows = [
            [
                str(i + 1),
                str(r["NATUREZA_APURADA"])[:60],
                f"{int(r['N']):,}".replace(",", "."),
                f"{r['N'] / d['total_periodo'] * 100:.1f}%",
            ]
            for i, (_, r) in enumerate(d["nat_counts"].head(20).iterrows())
        ]
        _pdf_table(pdf, headers, col_widths, rows)

    # Insights
    pdf.add_page()
    _pdf_section_title(pdf, "")
    _pdf_insights(pdf, insights)

    _progress("Finalizando...")
    return bytes(pdf.output())
