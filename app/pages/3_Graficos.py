"""Gráficos — Epitâmetro de Quintiliano aplicado à análise criminal.

Responde as 7 circunstâncias (máximo possível com os dados do BO público):
  • O quê?    (Quid)          → Gauges YoY + Evolução Mensal + Ranking Naturezas
  • Quando?   (Quando)        → DESC_PERIODO (período do dia) + Dia da semana
  • Onde?     (Ubi)           → DESCR_TIPOLOCAL (subtraídos: celulares/veículos/objetos)
  • Como?     (Quomodo)       → DESCR_CONDUTA (modo de execução)
  • Quem?     (Quis)          → não disponível no BO público
  • Por quê?  (Cur)           → não disponível no BO público
  • Com quê?  (Quibus auxiliis) → não disponível no BO público
"""
from __future__ import annotations

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from lib.branding import apply_brand, header
from lib.filters import sidebar_filters, sidebar_footer
from lib import data
from lib.downloads import download_buttons

apply_brand("Home · InsightGeoLab AI")
header("Gráficos · SP-Capital",
       "Epitâmetro de Quintiliano — O quê? Quando? Onde? Como?")

f = sidebar_filters()
sidebar_footer()

serie = (
    data.serie_contextual_conduta(f.dp_cod, f.condutas)
    if f.condutas else
    data.serie_contextual(f.dp_cod)
)
if serie.empty:
    if f.condutas:
        st.info("Sem dados para a combinação de Conduta + período selecionados.")
    elif f.dp_cod:
        st.info(
            f"Sem dados para a delegacia **{f.dp_des}**. Tente outra DP ou "
            f"volte pra **Todos os DPs** na sidebar."
        )
    else:
        st.info(
            "Ainda não há agregados em `data/aggregates/`. "
            "Rode `python pipeline/run_all.py` depois de colocar os .xlsx em `data/raw/ssp/`."
        )
    st.stop()

if f.dp_cod:
    st.info(
        f"🏛️ **Escopo ativo:** Delegacia `{f.dp_des}` — todos os gráficos abaixo "
        f"são restritos a essa DP.",
        icon="🏛️",
    )

mask = f.mask_date(serie) & f.mask_natureza(serie)
serie_f = serie.loc[mask]

# Banner do framework analítico
with st.expander("ℹ️ Epitâmetro de Quintiliano — sobre esta página", expanded=False):
    st.markdown(
        """
        O **Epitâmetro de Quintiliano** é o roteiro clássico de análise criminal que
        organiza as circunstâncias do delito em 7 perguntas. Esta página responde o
        **máximo possível** com os dados do Boletim de Ocorrência público (SSP-SP):

        | Pergunta | Seção | Fonte de dados |
        |---|---|---|
        | **O quê?** (Quid) | Gauges · Evolução · Ranking | `NATUREZA_APURADA` |
        | **Quando?** (Quando) | Período do dia · Dia da semana | `DESC_PERIODO` + `DIA_SEMANA` |
        | **Onde?** (Ubi) | Tipo de local | `DESCR_TIPOLOCAL` (subtraídos) |
        | **Como?** (Quomodo) | Conduta criminal | `DESCR_CONDUTA` |
        | **Quem?** / **Por quê?** / **Com quê?** | — | *não disponível no BO público* |
        """
    )


# =========================================================================
# 1) O QUÊ? — Gauges YoY
# =========================================================================
st.subheader("O quê? — Variação % vs. mesmo período do ano anterior")
st.caption("Epitâmetro: **Quid** · Fonte: série estadual SP-Capital")

d_prev_ini, d_prev_fim = f.prev_year_window()
periodo_atual_label = (
    f"{f.data_ini.strftime('%d/%m/%Y')} → {f.data_fim.strftime('%d/%m/%Y')}"
)
periodo_prev_label = (
    f"{d_prev_ini.strftime('%d/%m/%Y')} → {d_prev_fim.strftime('%d/%m/%Y')}"
)
st.caption(
    f"Período atual: **{periodo_atual_label}** · "
    f"Comparação: **{periodo_prev_label}**"
)


def _sum_range(df: pd.DataFrame, d_ini, d_fim, natureza: str | None = None) -> int:
    if df.empty:
        return 0
    if "DATA" in df.columns:
        s = pd.to_datetime(df["DATA"], errors="coerce")
    else:
        s = pd.to_datetime(
            df["ANO"].astype("Int64").astype("string") + "-"
            + df["MES"].astype("Int64").astype("string").str.zfill(2) + "-01",
            errors="coerce",
        )
    m = s.between(pd.Timestamp(d_ini), pd.Timestamp(d_fim))
    if natureza is not None:
        m &= df["NATUREZA_APURADA"] == natureza
    return int(df.loc[m, "N"].sum())


def _gauge(title: str, atual: int, prev: int) -> go.Figure:
    if prev > 0:
        delta_pct = (atual - prev) / prev * 100.0
    else:
        delta_pct = None
    gauge_val = 0.0 if delta_pct is None else max(-200.0, min(200.0, delta_pct))
    if delta_pct is None:
        bar_color = "#9ca3af"
    elif delta_pct <= -10:
        bar_color = "#15803d"
    elif delta_pct <= 0:
        bar_color = "#65a30d"
    elif delta_pct <= 10:
        bar_color = "#f59e0b"
    else:
        bar_color = "#dc2626"
    fig = go.Figure(go.Indicator(
        mode="gauge+number+delta" if delta_pct is not None else "gauge+number",
        value=atual,
        number={"valueformat": ",.0f"},
        delta=(
            {"reference": prev, "relative": True, "valueformat": ".1%",
             "increasing": {"color": "#dc2626"},
             "decreasing": {"color": "#15803d"}}
            if delta_pct is not None else None
        ),
        title={"text": f"<b>{title}</b>", "font": {"size": 13}},
        gauge={
            "axis": {"range": [-50, 50], "tickformat": ".0f",
                     "ticksuffix": "%", "tickfont": {"size": 9}},
            "bar": {"color": bar_color, "thickness": 0.35},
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
                "thickness": 0.9, "value": gauge_val,
            },
        },
    ))
    fig.update_layout(
        height=220, margin=dict(l=10, r=10, t=40, b=10),
        paper_bgcolor="white",
    )
    return fig


if f.naturezas:
    naturezas_ord = sorted(f.naturezas)
    n_cols = min(3, len(naturezas_ord))
    rows = [naturezas_ord[i:i + n_cols] for i in range(0, len(naturezas_ord), n_cols)]
    for row in rows:
        cols = st.columns(n_cols)
        for i, nat in enumerate(row):
            atual = _sum_range(serie, f.data_ini, f.data_fim, natureza=nat)
            prev  = _sum_range(serie, d_prev_ini, d_prev_fim, natureza=nat)
            cols[i].plotly_chart(
                _gauge(nat, atual, prev), use_container_width=True,
                config={"displayModeBar": False},
            )
else:
    atual_tot = _sum_range(serie, f.data_ini, f.data_fim)
    prev_tot  = _sum_range(serie, d_prev_ini, d_prev_fim)
    c = st.columns([1, 2, 1])[1]
    c.plotly_chart(
        _gauge("TODAS AS NATUREZAS", atual_tot, prev_tot),
        use_container_width=True, config={"displayModeBar": False},
    )
    st.caption(
        "💡 Selecione naturezas específicas na sidebar para gauges individuais."
    )

st.divider()


# =========================================================================
# 2) O QUÊ? — Evolução mensal
# =========================================================================
st.subheader("O quê? — Evolução mensal por indicador")
st.caption("Epitâmetro: **Quid** · Fonte: série estadual SP-Capital")

serie_mes = (
    serie_f.groupby(["DATA", "NATUREZA_APURADA"], as_index=False, observed=True)["N"]
    .sum().sort_values(["DATA", "NATUREZA_APURADA"])
)
fig = px.bar(
    serie_mes, x="DATA", y="N",
    color="NATUREZA_APURADA",
    barmode="stack",
    color_discrete_sequence=px.colors.qualitative.Set2,
    labels={"N": "Ocorrências", "DATA": "Mês",
            "NATUREZA_APURADA": "Indicador criminal"},
)
fig.update_layout(
    height=440, margin=dict(l=10, r=10, t=10, b=10),
    xaxis_title=None, yaxis_title="Ocorrências",
    legend=dict(orientation="h", y=-0.18, x=0),
)
st.plotly_chart(fig, use_container_width=True)

st.divider()


# =========================================================================
# 3) O QUÊ? — Ranking Top 20 naturezas
# =========================================================================
st.subheader("O quê? — Naturezas mais registradas no período selecionado")
st.caption("Epitâmetro: **Quid** · Fonte: série estadual SP-Capital")

top_totais = (
    serie_f.groupby("NATUREZA_APURADA", as_index=False)["N"].sum()
    .sort_values("N", ascending=False).head(20)
)
top_ano = (
    serie_f[serie_f["NATUREZA_APURADA"].isin(top_totais["NATUREZA_APURADA"])]
    .groupby(["NATUREZA_APURADA", "ANO"], as_index=False, observed=True)["N"].sum()
)
order_nat = top_totais["NATUREZA_APURADA"][::-1].tolist()
top_ano["NATUREZA_APURADA"] = pd.Categorical(
    top_ano["NATUREZA_APURADA"], categories=order_nat, ordered=True,
)
top_ano["ANO"] = top_ano["ANO"].astype("Int64").astype("string")
anos_ord = sorted(top_ano["ANO"].dropna().unique().tolist())
if len(anos_ord) >= 2:
    stops = [i / (len(anos_ord) - 1) for i in range(len(anos_ord))]
    paleta_ano = px.colors.sample_colorscale("Viridis", stops)
else:
    paleta_ano = ["#440154"]
color_map_ano = dict(zip(anos_ord, paleta_ano))
top_ano = top_ano.sort_values(["NATUREZA_APURADA", "ANO"])
fig2 = px.bar(
    top_ano, x="N", y="NATUREZA_APURADA",
    color="ANO",
    category_orders={"ANO": anos_ord, "NATUREZA_APURADA": order_nat},
    color_discrete_map=color_map_ano,
    orientation="h",
    barmode="stack",
    labels={"N": "Ocorrências", "NATUREZA_APURADA": "Indicador", "ANO": "Ano"},
)
fig2.update_layout(
    height=540,
    yaxis=dict(autorange="reversed"),
    margin=dict(l=10, r=10, t=10, b=10),
    xaxis_title="Ocorrências", yaxis_title=None,
    legend=dict(
        orientation="h", y=-0.12, x=0,
        title=dict(text="<b>Ano (período)</b>"),
        itemsizing="constant", traceorder="normal",
    ),
)
st.plotly_chart(fig2, use_container_width=True)

st.divider()


# =========================================================================
# 4) QUANDO? — Período do dia (DESC_PERIODO) + Dia da semana
# =========================================================================
st.subheader("Quando acontece? — Período do dia e dia da semana")
st.caption("Epitâmetro: **Quando** · Fonte: `matriz_hora_dia` (todos os BOs filtrados)")

_ORDEM_PERIODO = ["De Madrugada", "Pela Manhã", "A Tarde", "A Noite"]
_CORES_PERIODO = {
    "De Madrugada": "#1e3a5f",
    "Pela Manhã":   "#f59e0b",
    "A Tarde":      "#ef4444",
    "A Noite":      "#6d28d9",
}

df_hdm = data.matriz_hora_dia()
if df_hdm.empty:
    st.warning(
        "Agregado `matriz_hora_dia.parquet` não encontrado. "
        "Rode `python pipeline/run_all.py`."
    )
else:
    mask_hdm = f.mask_date(df_hdm) & f.mask_natureza(df_hdm) & f.mask_dp(df_hdm)
    hdm_f = df_hdm.loc[mask_hdm]

    if hdm_f.empty:
        st.info("Sem dados para o filtro atual na matriz hora × dia.")
    else:
        col_per, col_dia = st.columns(2)

        # --- Período do dia ---
        # DESC_PERIODO pode estar nulo para dados recentes; fallback via FAIXA_HORA.
        def _faixa_to_periodo(faixa: str) -> str:
            """Deriva período do dia a partir da hora inicial da faixa."""
            hora = faixa.split(chr(8211))[0].split("–")[0].strip()  # antes do traço
            if hora in ("00:00", "00:01"):
                return "De Madrugada"
            if hora.startswith("06"):
                return "Pela Manhã"
            if hora.startswith("12"):
                return "A Tarde"
            if hora.startswith("18"):
                return "A Noite"
            return "De Madrugada"

        hdm_per = hdm_f.copy()
        nulos_periodo = hdm_per["DESC_PERIODO"].isna() | (hdm_per["DESC_PERIODO"].astype(str).str.strip() == "")
        if nulos_periodo.any():
            hdm_per.loc[nulos_periodo, "DESC_PERIODO"] = (
                hdm_per.loc[nulos_periodo, "FAIXA_HORA"]
                .astype(str).str.strip()
                .map(_faixa_to_periodo)
            )

        # Normaliza case antes do groupby (dados antigos têm "A noite", novos "A Noite")
        hdm_per["DESC_PERIODO"] = hdm_per["DESC_PERIODO"].astype(str).str.strip().str.title()

        periodo_agg = (
            hdm_per.groupby("DESC_PERIODO", as_index=False, observed=True)["N"].sum()
            .dropna(subset=["DESC_PERIODO"])
        )
        periodo_agg["DESC_PERIODO"] = periodo_agg["DESC_PERIODO"].astype(str)
        periodo_agg["_ord"] = periodo_agg["DESC_PERIODO"].map(
            {v: i for i, v in enumerate(_ORDEM_PERIODO)}
        ).fillna(99)
        periodo_agg = periodo_agg.sort_values("_ord", ascending=False)

        total_per = periodo_agg["N"].sum() or 1
        periodo_agg["PCT"] = periodo_agg["N"] / total_per * 100
        periodo_agg["COR"] = periodo_agg["DESC_PERIODO"].map(_CORES_PERIODO).fillna("#9ca3af")

        fig_per = go.Figure(go.Bar(
            x=periodo_agg["N"],
            y=periodo_agg["DESC_PERIODO"],
            orientation="h",
            marker_color=periodo_agg["COR"].tolist(),
            text=[f"{n:,.0f}  ({p:.1f}%)".replace(",", ".")
                  for n, p in zip(periodo_agg["N"], periodo_agg["PCT"])],
            textposition="outside",
            hovertemplate="<b>%{y}</b><br>%{x:,.0f} ocorrências<extra></extra>",
        ))
        fig_per.update_layout(
            height=320, showlegend=False,
            margin=dict(l=10, r=120, t=40, b=10),
            xaxis_title="Ocorrências", yaxis_title=None,
            title=dict(text="Período do dia", font=dict(size=13)),
        )
        col_per.plotly_chart(fig_per, use_container_width=True)

        # --- Dia da semana ---
        dia_agg = (
            hdm_f.groupby("DIA_SEMANA", as_index=False, observed=True)["N"].sum()
        )
        dia_agg["DIA_ORD"] = (
            dia_agg["DIA_SEMANA"].str.extract(r"^(\d+)\.")[0].astype(float)
        )
        dia_agg["DIA_LABEL"] = (
            dia_agg["DIA_SEMANA"].str.replace(r"^\d+\.", "", regex=True).str.title()
        )
        dia_agg = dia_agg.sort_values("DIA_ORD")

        total_dia = dia_agg["N"].sum() or 1
        dia_agg["PCT"] = dia_agg["N"] / total_dia * 100

        # Destaca fins de semana
        CORES_DIA = [
            "#dc2626" if d in (1, 7) else "#3b82f6"
            for d in dia_agg["DIA_ORD"].astype(int).tolist()
        ]

        fig_dia = go.Figure(go.Bar(
            x=dia_agg["DIA_LABEL"],
            y=dia_agg["N"],
            marker_color=CORES_DIA,
            text=[f"{n:,.0f}<br>({p:.1f}%)".replace(",", ".")
                  for n, p in zip(dia_agg["N"], dia_agg["PCT"])],
            textposition="outside",
            hovertemplate="<b>%{x}</b><br>%{y:,.0f} ocorrências<extra></extra>",
        ))
        fig_dia.update_layout(
            height=320, showlegend=False,
            margin=dict(l=10, r=10, t=40, b=10),
            xaxis_title=None, yaxis_title="Ocorrências",
            title=dict(text="Dia da semana (🔴 fim de semana)", font=dict(size=13)),
            yaxis=dict(range=[0, dia_agg["N"].max() * 1.25]),
        )
        col_dia.plotly_chart(fig_dia, use_container_width=True)

st.divider()


# =========================================================================
# 5) ONDE? — Tipo de local (DESCR_TIPOLOCAL)
# =========================================================================
st.subheader("Onde acontece? — Tipo de local")
st.caption(
    "Epitâmetro: **Ubi** · Fonte: BOs de subtraídos (celulares, veículos e objetos) — "
    "única fonte pública com `DESCR_TIPOLOCAL` preenchida."
)

df_tlp = data.subtraidos_tipolocal_periodo()
if df_tlp.empty:
    st.warning(
        "Dados de subtraídos não disponíveis. "
        "Rode `python pipeline/run_all.py`."
    )
else:
    mask_tlp = f.mask_date(df_tlp) & f.mask_dp(df_tlp)
    tlp_f = df_tlp.loc[mask_tlp].copy()

    if tlp_f.empty:
        st.info("Sem dados de subtraídos para o filtro de data/DP atual.")
    else:
        # --- Via Pública: KPI de destaque separado do ranking ---
        local_agg_total = (
            tlp_f.groupby("DESCR_TIPOLOCAL", as_index=False, observed=True)["N"].sum()
            .dropna(subset=["DESCR_TIPOLOCAL"])
        )
        total_geral = local_agg_total["N"].sum() or 1

        via_publica_row = local_agg_total[
            local_agg_total["DESCR_TIPOLOCAL"].str.strip().str.lower() == "via pública"
        ]
        n_via_publica = int(via_publica_row["N"].sum())
        pct_via_publica = n_via_publica / total_geral * 100

        kv1, kv2, kv3 = st.columns(3)
        kv1.metric(
            "Via Pública",
            f"{n_via_publica:,}".replace(",", "."),
            help="Total de subtraídos em Via Pública — exibido separadamente "
                 "por ser muito superior às demais categorias.",
        )
        kv2.metric(
            "% do total de subtraídos",
            f"{pct_via_publica:.1f}%",
        )
        kv3.metric(
            "Demais locais",
            f"{int(total_geral - n_via_publica):,}".replace(",", "."),
        )
        st.caption(
            "ℹ️ **Via Pública** é exibida como KPI e excluída do ranking abaixo — "
            "seu volume é muito superior às demais categorias e comprimiria o gráfico."
        )

        # --- Top 15 tipos de local (sem Via Pública) ---
        local_sem_vp = local_agg_total[
            local_agg_total["DESCR_TIPOLOCAL"].str.strip().str.lower() != "via pública"
        ]
        top_local = local_sem_vp.sort_values("N", ascending=False).head(15)
        top_local_asc = top_local.sort_values("N", ascending=True)
        total_loc = top_local["N"].sum() or 1
        top_local_asc["PCT"] = top_local_asc["N"] / total_loc * 100

        fig_local = go.Figure(go.Bar(
            x=top_local_asc["N"],
            y=top_local_asc["DESCR_TIPOLOCAL"],
            orientation="h",
            marker=dict(
                color=top_local_asc["N"],
                colorscale="YlOrRd",
                showscale=False,
            ),
            text=[f"{n:,.0f}  ({p:.1f}%)".replace(",", ".")
                  for n, p in zip(top_local_asc["N"], top_local_asc["PCT"])],
            textposition="outside",
            hovertemplate="<b>%{y}</b><br>%{x:,.0f} subtraídos<extra></extra>",
        ))
        fig_local.update_layout(
            height=450,
            margin=dict(l=10, r=130, t=40, b=10),
            xaxis_title="Subtraídos (celulares + veículos + objetos)",
            yaxis_title=None,
            title=dict(text="Top 15 — Tipo de local (exceto Via Pública)", font=dict(size=13)),
        )
        st.plotly_chart(fig_local, use_container_width=True)

        # --- Heatmap: TIPOLOCAL × PERIODO ---
        if "DESCR_PERIODO" in tlp_f.columns:
            top15_nomes = top_local["DESCR_TIPOLOCAL"].tolist()
            heat_df = (
                tlp_f[tlp_f["DESCR_TIPOLOCAL"].isin(top15_nomes)]
                .groupby(["DESCR_TIPOLOCAL", "DESCR_PERIODO"],
                          as_index=False, observed=True)["N"].sum()
                .dropna(subset=["DESCR_TIPOLOCAL", "DESCR_PERIODO"])
            )
            if not heat_df.empty:
                heat_pivot = heat_df.pivot_table(
                    index="DESCR_TIPOLOCAL", columns="DESCR_PERIODO",
                    values="N", fill_value=0,
                )
                col_order = [c for c in
                             ["De Madrugada", "Pela Manhã", "A Tarde", "A Noite", "Hora Incerta"]
                             if c in heat_pivot.columns]
                heat_pivot = heat_pivot[col_order]
                # Ordena linhas pelo total descrescente (mais frequente no topo)
                heat_pivot = heat_pivot.loc[
                    heat_pivot.sum(axis=1).sort_values(ascending=False).index
                ]

                fig_heat = go.Figure(go.Heatmap(
                    z=heat_pivot.values,
                    x=heat_pivot.columns.tolist(),
                    y=heat_pivot.index.tolist(),
                    colorscale="YlOrRd",
                    text=[[f"{v:,.0f}".replace(",", ".") for v in row]
                          for row in heat_pivot.values],
                    texttemplate="%{text}",
                    hovertemplate=(
                        "<b>%{y}</b><br>%{x}: %{z:,.0f} subtraídos<extra></extra>"
                    ),
                ))
                fig_heat.update_layout(
                    height=420,
                    margin=dict(l=10, r=10, t=45, b=10),
                    xaxis_title=None, yaxis_title=None,
                    title=dict(
                        text="Local × Período do dia (subtraídos)",
                        font=dict(size=13),
                    ),
                )
                st.plotly_chart(fig_heat, use_container_width=True)

st.divider()


# =========================================================================
# 6) COMO? — Conduta criminal (DESCR_CONDUTA)
# =========================================================================
st.subheader("Como acontece? — Conduta criminal")
st.caption("Epitâmetro: **Quomodo** · Fonte: `serie_conduta` (BOs com conduta preenchida)")

df_cond = data.serie_conduta()
if df_cond.empty:
    st.warning(
        "Série de condutas não disponível. "
        "Rode `python pipeline/run_all.py`."
    )
else:
    mask_cond = f.mask_date(df_cond) & f.mask_natureza(df_cond)
    cond_f = df_cond.loc[mask_cond]

    if cond_f.empty:
        st.info("Sem dados de conduta para o filtro atual.")
    else:
        cond_agg_total = (
            cond_f.groupby("DESCR_CONDUTA", as_index=False)["N"].sum()
        )
        total_geral_cond = cond_agg_total["N"].sum() or 1

        # "Outros" é categoria agregadora sem valor analítico — exibida como nota
        outros_mask = cond_agg_total["DESCR_CONDUTA"].str.strip().str.upper() == "OUTROS"
        n_outros = int(cond_agg_total.loc[outros_mask, "N"].sum())
        pct_outros = n_outros / total_geral_cond * 100

        cond_sem_outros = cond_agg_total[~outros_mask]
        top_cond = cond_sem_outros.sort_values("N", ascending=False).head(15)
        total_cond = top_cond["N"].sum() or 1
        top_cond_asc = top_cond.sort_values("N", ascending=True)
        top_cond_asc["PCT"] = top_cond_asc["N"] / total_cond * 100

        fig_cond = go.Figure(go.Bar(
            x=top_cond_asc["N"],
            y=top_cond_asc["DESCR_CONDUTA"],
            orientation="h",
            marker=dict(
                color=top_cond_asc["N"],
                colorscale="Purples",
                showscale=False,
            ),
            text=[f"{n:,.0f}  ({p:.1f}%)".replace(",", ".")
                  for n, p in zip(top_cond_asc["N"], top_cond_asc["PCT"])],
            textposition="outside",
            hovertemplate="<b>%{y}</b><br>%{x:,.0f} ocorrências<extra></extra>",
        ))
        fig_cond.update_layout(
            height=450,
            margin=dict(l=10, r=130, t=40, b=10),
            xaxis_title="Ocorrências", yaxis_title=None,
            title=dict(text="Top 15 — Conduta criminal (exceto 'Outros')", font=dict(size=13)),
        )
        st.plotly_chart(fig_cond, use_container_width=True)
        if n_outros > 0:
            st.caption(
                f"ℹ️ A conduta **'Outros'** ({n_outros:,} ocorrências · {pct_outros:.1f}% do total) "
                "foi excluída do ranking por ser uma categoria agregadora sem valor analítico "
                "discriminante (agrupa todos os modos de execução não classificados).".replace(",", ".")
            )

        # Conduta × Natureza (heatmap) — só se houver naturezas selecionadas
        if f.naturezas and len(f.naturezas) <= 8:
            top15_cond_nomes = top_cond["DESCR_CONDUTA"].tolist()
            cn_df = (
                cond_f[cond_f["DESCR_CONDUTA"].isin(top15_cond_nomes)]
                .groupby(["DESCR_CONDUTA", "NATUREZA_APURADA"],
                          as_index=False, observed=True)["N"].sum()
            )
            if not cn_df.empty:
                cn_pivot = cn_df.pivot_table(
                    index="DESCR_CONDUTA", columns="NATUREZA_APURADA",
                    values="N", fill_value=0,
                )
                cn_pivot = cn_pivot.loc[
                    cn_pivot.sum(axis=1).sort_values(ascending=False).index
                ]
                fig_cn = go.Figure(go.Heatmap(
                    z=cn_pivot.values,
                    x=cn_pivot.columns.tolist(),
                    y=cn_pivot.index.tolist(),
                    colorscale="Purples",
                    text=[[f"{v:,.0f}".replace(",", ".") for v in row]
                          for row in cn_pivot.values],
                    texttemplate="%{text}",
                    hovertemplate=(
                        "<b>%{y}</b> × %{x}<br>%{z:,.0f} ocorrências<extra></extra>"
                    ),
                ))
                fig_cn.update_layout(
                    height=400,
                    margin=dict(l=10, r=10, t=45, b=10),
                    xaxis_title=None, yaxis_title=None,
                    title=dict(
                        text="Conduta × Natureza criminal",
                        font=dict(size=13),
                    ),
                )
                st.plotly_chart(fig_cn, use_container_width=True)


# =========================================================================
# 7) Export
# =========================================================================
st.divider()
st.subheader("Exportar dados filtrados")
download_buttons(
    serie_f.drop(columns=["DATA"]),
    basename="serie_estadual",
    meta={
        "data_inicio": str(f.data_ini), "data_fim": str(f.data_fim),
        "naturezas": ", ".join(f.naturezas) if f.naturezas else "todas",
        "fonte": "SSP-SP",
    },
)
