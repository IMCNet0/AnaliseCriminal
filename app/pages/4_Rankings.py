"""Rankings e comparativos entre unidades geográficas.

Escopo (abr/2026): apenas dois recortes — **Delegacia (DP)** e
**Setor Censitário**. Os recortes PMESP (Comando/Batalhão/Companhia) e
Município foram retirados da visão desta rodada a pedido do cliente para
simplificar a navegação; continuam disponíveis nos agregados caso sejam
reintroduzidos futuramente.

- Barras EMPILHADAS: cada natureza selecionada vira uma cor distinta dentro
  da barra da unidade — assim o usuário enxerga a composição por indicador
  criminal em um único ranking.
- Setor Censitário é um recorte de ~250k polígonos: o Top-N padrão limita
  a visualização às unidades com maior volume.
"""
from __future__ import annotations

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd
import streamlit as st
import plotly.express as px

from lib.branding import apply_brand, header
from lib.filters import sidebar_filters, sidebar_footer
from lib import data
from lib.downloads import download_buttons

apply_brand("Rankings · InsightGeoLab AI")
header("Rankings · SP-Capital",
       "Rankings e comparativos por recorte geográfico (Cidade de São Paulo)")

f = sidebar_filters()
sidebar_footer()

# ---------------------------------------------------------------------------
# Recorte local: apenas DP e Setor Censitário (rodada abr/2026).
# Respeita o recorte da sidebar quando compatível; senão cai no default DP.
# ---------------------------------------------------------------------------
RECORTES_RANKING = ["Delegacia (DP)", "Setor Censitário"]
if f.recorte in RECORTES_RANKING:
    _default_idx = RECORTES_RANKING.index(f.recorte)
else:
    _default_idx = 0

recorte_rank = st.selectbox(
    "Recorte do ranking", RECORTES_RANKING, index=_default_idx,
    help="Apenas Delegacia (DP) e Setor Censitário estão disponíveis nesta visão.",
)

if f.condutas and recorte_rank == "Delegacia (DP)":
    df = data.por_dp_conduta_filtrado(f.condutas)
    data_key = "DpGeoCod"
    if df.empty:
        st.info("Sem dados para as condutas selecionadas. Verifique o filtro ou rode `python pipeline/run_all.py`.")
        st.stop()
else:
    loader, data_key = data.RECORTE_LOADER[recorte_rank]
    df = loader()
    if df.empty:
        st.info("Agregados ainda não gerados. Rode `python pipeline/run_all.py`.")
        st.stop()
    if f.condutas and recorte_rank == "Setor Censitário":
        st.caption("ℹ️ Filtro Conduta não disponível para Setor Censitário — exibindo todos.")


# ---------------------------------------------------------------------------
# Label legível por recorte (DP e Setor Censitário).
# ---------------------------------------------------------------------------
def _build_label(df_: pd.DataFrame, recorte: str) -> pd.Series:
    if recorte == "Delegacia (DP)":
        # DpGeoDes traz o nome (ex.: "1º DP - CENTRO"); DpGeoCod é fallback.
        col = "DpGeoDes" if "DpGeoDes" in df_.columns else "DpGeoCod"
        return df_[col].astype("string").fillna("?")
    if recorte == "Setor Censitário":
        return df_["sc_cod"].astype("string").fillna("?")
    # Fallback: usa a própria chave de dados
    return df_[data_key].astype("string").fillna("?")


df = df.copy()
df["__label__"] = _build_label(df, recorte_rank)

mask = f.mask_date(df) & f.mask_natureza(df)
top_n = st.slider("Top N", 5, 50, 15)


# ---------------------------------------------------------------------------
# Agregação por UNIDADE × NATUREZA (duas dimensões → barras empilhadas)
# ---------------------------------------------------------------------------
ranking = (
    df.loc[mask]
    .groupby([data_key, "__label__", "NATUREZA_APURADA"],
             as_index=False, observed=True)["N"].sum()
)

# Pega Top-N unidades pelo total agregado (somando naturezas) — depois
# restringe o ranking às naturezas dessas unidades.
totals = (
    ranking.groupby([data_key, "__label__"], as_index=False, observed=True)["N"]
    .sum().sort_values("N", ascending=False).head(top_n)
)

# --- Quando há filtro de DP ativo e o recorte é Delegacia: garante que a
# DP selecionada apareça sempre em 1ª posição para fins comparativos. ----
_pinned_label: str | None = None
if f.dp_cod and recorte_rank == "Delegacia (DP)":
    sel_key = str(f.dp_cod).strip()

    # Normaliza a coluna de chave do totals para comparar com f.dp_cod.
    def _norm_keys(s: pd.Series) -> pd.Series:
        nums = pd.to_numeric(s, errors="coerce")
        valid = nums.dropna()
        if not valid.empty and (valid == valid.astype("int64")).all():
            return nums.astype("Int64").astype("string")
        return s.astype("string").str.strip()

    totals_norm = _norm_keys(totals[data_key])
    sel_mask = totals_norm == sel_key

    if sel_mask.any():
        # DP já está no top-N — move-a para a posição 0.
        sel_rows   = totals[sel_mask]
        other_rows = totals[~sel_mask]
        totals = pd.concat([sel_rows, other_rows], ignore_index=True)
    else:
        # DP fora do top-N — busca no ranking completo e insere no topo.
        ranking_norm = _norm_keys(ranking[data_key])
        sel_rank_rows = ranking.loc[ranking_norm == sel_key]
        if not sel_rank_rows.empty:
            sel_total_row = (
                sel_rank_rows
                .groupby([data_key, "__label__"], as_index=False, observed=True)["N"]
                .sum()
            )
            other_rows = totals.head(top_n - 1)
            totals = pd.concat([sel_total_row, other_rows], ignore_index=True)
    if not totals.empty:
        _pinned_label = str(totals.iloc[0]["__label__"])

keep_keys = set(totals[data_key].tolist())
ranking_top = ranking[ranking[data_key].isin(keep_keys)].copy()
# Mantém a ordem (decrescente por total, DP selecionada sempre 1ª) no eixo Y.
order = totals["__label__"].tolist()
ranking_top["__label__"] = pd.Categorical(
    ranking_top["__label__"], categories=order, ordered=True,
)
ranking_top = ranking_top.sort_values(["__label__", "NATUREZA_APURADA"])


# ---------------------------------------------------------------------------
# Gráfico: barras HORIZONTAIS EMPILHADAS coloridas por NATUREZA_APURADA.
# ---------------------------------------------------------------------------
fig = px.bar(
    ranking_top,
    x="N", y="__label__",
    color="NATUREZA_APURADA",
    orientation="h",
    barmode="stack",
    color_discrete_sequence=px.colors.qualitative.Set2,
    labels={"__label__": recorte_rank, "N": "Ocorrências",
            "NATUREZA_APURADA": "Indicador criminal"},
)
fig.update_layout(
    height=max(380, 28 * len(order) + 80),
    yaxis=dict(autorange="reversed"),
    margin=dict(l=10, r=10, t=10, b=10),
    xaxis_title="Ocorrências", yaxis_title=None,
    legend=dict(orientation="h", y=-0.15, x=0),
)
st.plotly_chart(fig, use_container_width=True)

if _pinned_label:
    st.caption(
        f"★ **{_pinned_label}** aparece em 1ª posição por ser a delegacia "
        "do filtro ativo — independente do volume de ocorrências."
    )


# ---------------------------------------------------------------------------
# Tabela detalhada + export
# ---------------------------------------------------------------------------
st.subheader("Tabela detalhada")
# Pivot pra o usuário ler "unidade × natureza" cruzado, quando >1 natureza
if ranking_top["NATUREZA_APURADA"].nunique() > 1:
    pivot = (
        ranking_top.pivot_table(
            index="__label__", columns="NATUREZA_APURADA",
            values="N", aggfunc="sum", fill_value=0, observed=True,
        )
        .reindex(order)          # preserva a ordem do gráfico (DP pinada em 1º)
        .assign(Total=lambda d: d.sum(axis=1))
    )
    st.dataframe(pivot, use_container_width=True)
else:
    show = ranking_top[["__label__", "NATUREZA_APURADA", "N"]].rename(
        columns={"__label__": recorte_rank}
    )
    st.dataframe(show, use_container_width=True)

download_buttons(
    ranking_top.rename(columns={"__label__": recorte_rank}),
    basename=f"ranking_{recorte_rank.lower().replace(' ', '_').replace('(', '').replace(')', '')}",
    meta={
        "recorte": recorte_rank, "top_n": top_n,
        "data_inicio": str(f.data_ini), "data_fim": str(f.data_fim),
        "naturezas": ", ".join(f.naturezas) if f.naturezas else "todas",
    },
)

st.divider()

# ---------------------------------------------------------------------------
# Ranking de Logradouros (ruas) — fonte: subtraídos (celulares/veículos/objetos)
# ---------------------------------------------------------------------------
st.subheader("Ranking de Logradouros")
st.caption(
    "Top logradouros por volume de subtraídos (celulares, veículos e objetos). "
    "Única fonte pública SSP-SP com nível de rua preenchido."
)

df_log = data.logradouro_ranking()

if df_log.empty:
    st.warning(
        "Dados de logradouros não disponíveis. "
        "Rode `python pipeline/run_all.py`."
    )
else:
    # Filtro de data
    mask_log = f.mask_date(df_log)
    df_log_f = df_log.loc[mask_log].copy()

    if f.dp_cod:
        st.info(
            "ℹ️ O ranking de logradouros cobre **toda SP-Capital** — "
            "o dado público de subtraídos não possui granularidade de DP "
            "nesta dimensão. Use o filtro de **Bairro** abaixo para restringir.",
            icon="ℹ️",
        )

    col_fc1, col_fc2, col_fc3 = st.columns(3)

    # Filtro de fonte (Celulares / Veículos / Objetos)
    fontes_disp = sorted(df_log_f["FONTE"].dropna().unique().tolist())
    sel_fontes = col_fc1.multiselect(
        "Fonte", fontes_disp, default=fontes_disp,
        key="log_fontes",
    )
    if sel_fontes:
        df_log_f = df_log_f[df_log_f["FONTE"].isin(sel_fontes)]

    # Filtro de bairro (text input — busca parcial)
    bairro_q = col_fc2.text_input(
        "Filtrar por bairro (parcial)", value="", key="log_bairro",
    )
    if bairro_q.strip():
        df_log_f = df_log_f[
            df_log_f["BAIRRO"].str.contains(bairro_q.strip().upper(), case=False, na=False)
        ]

    top_n_log = col_fc3.slider("Top N logradouros", 5, 50, 20, key="log_topn")

    if df_log_f.empty:
        st.info("Sem dados para o filtro selecionado.")
    else:
        # Agrega por logradouro + bairro (RUBRICA como cor)
        log_agg = (
            df_log_f.groupby(["LOGRADOURO", "BAIRRO", "RUBRICA"],
                              as_index=False, observed=True)["N"].sum()
            # já agregado: volta de category para texto comum
            .astype({"LOGRADOURO": object, "BAIRRO": object, "RUBRICA": object})
        )
        top_log_totais = (
            log_agg.groupby(["LOGRADOURO", "BAIRRO"], as_index=False)["N"].sum()
            .sort_values("N", ascending=False).head(top_n_log)
        )
        top_log_totais["__label__"] = (
            top_log_totais["LOGRADOURO"].str.title()
            + " · "
            + top_log_totais["BAIRRO"]
        )
        top_log_agg = log_agg[
            log_agg["LOGRADOURO"].isin(top_log_totais["LOGRADOURO"])
        ].copy()
        top_log_agg["__label__"] = (
            top_log_agg["LOGRADOURO"].str.title()
            + " · "
            + top_log_agg["BAIRRO"]
        )

        # Ordem: maior total no topo (autorange reversed)
        order_log = top_log_totais["__label__"].tolist()[::-1]
        top_log_agg["__label__"] = pd.Categorical(
            top_log_agg["__label__"], categories=order_log, ordered=True,
        )

        fig_log = px.bar(
            top_log_agg.sort_values(["__label__", "RUBRICA"]),
            x="N", y="__label__",
            color="RUBRICA",
            orientation="h",
            barmode="stack",
            color_discrete_sequence=px.colors.qualitative.Set2,
            labels={
                "__label__": "Logradouro · Bairro",
                "N": "Subtraídos",
                "RUBRICA": "Rubrica",
            },
        )
        fig_log.update_layout(
            height=max(380, 26 * top_n_log + 80),
            yaxis=dict(autorange="reversed"),
            margin=dict(l=10, r=10, t=10, b=10),
            xaxis_title="Subtraídos (celulares + veículos + objetos)",
            yaxis_title=None,
            legend=dict(orientation="h", y=-0.15, x=0),
        )
        st.plotly_chart(fig_log, use_container_width=True)

        # Tabela detalhada
        with st.expander("Tabela detalhada"):
            tbl_log = (
                top_log_agg[["__label__", "RUBRICA", "N"]]
                .sort_values(["__label__", "N"], ascending=[True, False])
                .rename(columns={"__label__": "Logradouro · Bairro", "RUBRICA": "Rubrica"})
            )
            st.dataframe(tbl_log, use_container_width=True)

        download_buttons(
            top_log_totais[["LOGRADOURO", "BAIRRO", "N"]],
            basename="ranking_logradouros",
            meta={
                "data_inicio": str(f.data_ini), "data_fim": str(f.data_fim),
                "fontes": ", ".join(sel_fontes),
                "bairro_filtro": bairro_q or "todos",
            },
        )
