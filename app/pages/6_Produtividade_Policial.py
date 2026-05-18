"""Produtividade Policial — ranking de delegacias por indicadores operacionais.

Fonte: DadosProdutividade_XXXX.xlsx (SSP-SP) via pipeline/ingest_produtividade.py.
"""
from __future__ import annotations

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd
import streamlit as st
import plotly.express as px

from lib.branding import apply_brand, header
from lib.filters import (
    sidebar_footer,
    SS_DATA_INI, SS_DATA_FIM, SS_RECORTE, SS_DP, DP_TODOS, RECORTES,
    _echo_session_state, _bootstrap_defaults,
)
from lib import data as _lib_data
from lib.downloads import download_buttons

apply_brand("Produtividade Policial · InsightGeoLab AI")
header(
    "Produtividade Policial",
    "Ranking de delegacias por indicadores operacionais — SP-Capital (2024–2026)",
)

ROOT      = Path(__file__).resolve().parents[2]
PROD_PATH = ROOT / "data" / "aggregates" / "produtividade"

# Indicadores: rótulo → arquivo parquet
_INDICADORES: dict[str, str] = {
    "Presos e Apreendidos":        "PRESOS.parquet",
    "Veículos Recuperados":        "VEICULOS.parquet",
    "Armas de Fogo Apreendidas":   "ARMAS.parquet",
    "Entorpecentes Gramas":        "DROGAS_GRAMAS.parquet",
    "Apreensão de Entorpecentes":  "APREENSAO_ENTORPECENTE.parquet",
    "Flagrantes Lavrados":         "FLAGRANTES.parquet",
    "ECA":                         "ECA.parquet",
    "Prisões Efetuadas":           "PRISOES.parquet",
}

_RECORTES: dict[str, str] = {
    "Delegacia (DP)": "NOME_DELEGACIA",
    "Seccional":      "NOME_SECCIONAL",
    "Departamento":   "NOME_DEPARTAMENTO",
}

_SS_IND = "prod_indicadores"


@st.cache_data(show_spinner=False, ttl=3600)
def _load(arquivo: str) -> pd.DataFrame:
    path = PROD_PATH / arquivo
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(path)


# ---------------------------------------------------------------------------
# Sidebar — mesmo padrão das demais abas; naturezas → indicadores produtividade
# ---------------------------------------------------------------------------
_echo_session_state()

st.sidebar.markdown("## Filtros")

# Período (mesmas chaves que as outras abas — persiste entre páginas)
di_default, df_default = _bootstrap_defaults()
col_a, col_b = st.sidebar.columns(2)
data_ini = col_a.date_input("Data inicial", value=di_default, key=SS_DATA_INI, format="DD/MM/YYYY")
data_fim = col_b.date_input("Data final",   value=df_default, key=SS_DATA_FIM, format="DD/MM/YYYY")
if data_ini > data_fim:
    data_ini, data_fim = data_fim, data_ini

# Indicadores — substitui o multiselect de naturezas
if _SS_IND not in st.session_state:
    st.session_state[_SS_IND] = list(_INDICADORES.keys())[:1]
indicadores_sel: list[str] = st.sidebar.multiselect(
    "Indicadores (vazio = todos)",
    list(_INDICADORES.keys()),
    key=_SS_IND,
    help="Selecione um ou mais indicadores de produtividade policial.",
)
if not indicadores_sel:
    indicadores_sel = list(_INDICADORES.keys())

# Recorte geográfico (mesma chave SS_RECORTE das outras abas)
if st.session_state.get(SS_RECORTE) not in RECORTES:
    st.session_state[SS_RECORTE] = RECORTES[0]
st.sidebar.radio("Recorte geográfico", RECORTES, key=SS_RECORTE)

# Delegacia (mesma chave SS_DP)
dp_des: str | None = None
try:
    dp_df = _lib_data.dp_options()
except Exception:
    dp_df = None
if dp_df is not None and not dp_df.empty:
    opcoes = [DP_TODOS] + dp_df["DpGeoDes"].astype(str).tolist()
    if st.session_state.get(SS_DP) not in opcoes:
        st.session_state[SS_DP] = DP_TODOS
    escolhido = st.sidebar.selectbox("Delegacia (DP)", opcoes, key=SS_DP)
    if escolhido and escolhido != DP_TODOS:
        dp_des = escolhido

# Controles específicos de produtividade
st.sidebar.markdown("---")
recorte     = st.sidebar.selectbox("Recorte operacional", list(_RECORTES.keys()), key="prod_recorte")
col_recorte = _RECORTES[recorte]
top_n       = st.sidebar.slider("Top N unidades", 10, 50, 20, step=5, key="prod_topn")

# Tipo de prisão — só se "Presos e Apreendidos" estiver selecionado
tipo_sel: str | None = None
if "Presos e Apreendidos" in indicadores_sel and len(indicadores_sel) == 1:
    _df_presos = _load("PRESOS.parquet")
    if not _df_presos.empty:
        nat_vals  = sorted(_df_presos["NATUREZA_APURADA"].dropna().unique().tolist())
        tipo_opts = ["Todos os tipos"] + nat_vals
        tipo_raw  = st.sidebar.selectbox("Tipo de prisão", tipo_opts, key="prod_tipo")
        if tipo_raw != "Todos os tipos":
            tipo_sel = tipo_raw

sidebar_footer()

# ---------------------------------------------------------------------------
# Carrega e combina os indicadores selecionados
# ---------------------------------------------------------------------------
def _in_period(df: pd.DataFrame) -> pd.Series:
    ano = df["ANO_ESTATISTICA"]
    mes = df["MES_ESTATISTICA"]
    ano_ini, ano_fim = data_ini.year, data_fim.year
    mes_ini, mes_fim_v = data_ini.month, data_fim.month
    if ano_ini == ano_fim:
        return (ano == ano_ini) & mes.between(mes_ini, mes_fim_v)
    return (
        ((ano == ano_ini) & (mes >= mes_ini))
        | ((ano > ano_ini) & (ano < ano_fim))
        | ((ano == ano_fim) & (mes <= mes_fim_v))
    )

frames: list[pd.DataFrame] = []
missing: list[str] = []
for ind in indicadores_sel:
    arq = _INDICADORES[ind]
    df_ind = _load(arq)
    if df_ind.empty:
        missing.append(ind)
        continue
    df_filt = df_ind[_in_period(df_ind)].copy()
    if tipo_sel and arq == "PRESOS.parquet":
        df_filt = df_filt[df_filt["NATUREZA_APURADA"] == tipo_sel]
    if dp_des:
        mask_dp = df_filt["NOME_DELEGACIA"].str.strip().str.upper() == dp_des.strip().upper()
        if mask_dp.any():
            df_filt = df_filt[mask_dp]
    df_filt["INDICADOR"] = ind
    frames.append(df_filt)

if missing:
    st.warning(
        f"Parquets não encontrados para: {', '.join(missing)}. "
        "Execute `python pipeline/ingest_produtividade.py`."
    )
if not frames:
    st.info("Sem dados para o período e indicadores selecionados.")
    st.stop()

df_all = pd.concat(frames, ignore_index=True)

# ---------------------------------------------------------------------------
# Agregações
# ---------------------------------------------------------------------------
# Ranking combinado (total por unidade, todos os indicadores somados)
rank_full = (
    df_all.groupby(col_recorte, observed=True)
    .size()
    .reset_index(name="N")
    .sort_values("N", ascending=False)
    .reset_index(drop=True)
)
rank_full.index += 1

ranking  = rank_full.head(top_n)
total    = int(rank_full["N"].sum())
total_rk = int(ranking["N"].sum())
pct_rk   = total_rk / total * 100 if total > 0 else 0

# ---------------------------------------------------------------------------
# KPIs
# ---------------------------------------------------------------------------
periodo_str = f"{data_ini.strftime('%d/%m/%Y')} a {data_fim.strftime('%d/%m/%Y')}"
c1, c2, c3, c4 = st.columns(4)
with c1:
    st.metric("Total no período", f"{total:,}".replace(",", "."), periodo_str)
with c2:
    st.metric(
        f"Top {top_n} ({recorte})",
        f"{total_rk:,}".replace(",", "."),
        f"{pct_rk:.1f}% do total",
    )
with c3:
    st.metric(f"{recorte}s com dados", int(rank_full.shape[0]))
with c4:
    top1_nome = ranking.iloc[0][col_recorte] if not ranking.empty else "—"
    top1_val  = int(ranking.iloc[0]["N"])    if not ranking.empty else 0
    st.metric("1º lugar", f"{top1_val:,}".replace(",", "."), top1_nome[:40])

st.divider()

# ---------------------------------------------------------------------------
# Gráfico de ranking
# — 1 indicador: barras simples coloridas por volume
# — múltiplos: barras empilhadas por indicador
# ---------------------------------------------------------------------------
top_nomes  = ranking[col_recorte].tolist()
df_plot    = df_all[df_all[col_recorte].isin(top_nomes)].copy()

rank_by_ind = (
    df_plot.groupby([col_recorte, "INDICADOR"], observed=True)
    .size()
    .reset_index(name="N")
)
# Ordena unidades pelo total (mesma ordem do ranking)
rank_by_ind[col_recorte] = pd.Categorical(
    rank_by_ind[col_recorte], categories=top_nomes[::-1], ordered=True
)
rank_by_ind = rank_by_ind.sort_values(col_recorte)

if len(indicadores_sel) == 1:
    fig_rank = px.bar(
        rank_by_ind,
        x="N", y=col_recorte,
        orientation="h",
        title=f"Ranking — {indicadores_sel[0]} por {recorte} · Top {top_n}",
        labels={"N": "Registros", col_recorte: recorte},
        color="N",
        color_continuous_scale="Blues",
        text="N",
    )
    fig_rank.update_traces(texttemplate="%{text:,.0f}", textposition="outside")
    fig_rank.update_layout(coloraxis_showscale=False)
else:
    fig_rank = px.bar(
        rank_by_ind,
        x="N", y=col_recorte,
        color="INDICADOR",
        orientation="h",
        title=f"Ranking Combinado por {recorte} · Top {top_n}",
        labels={"N": "Registros", col_recorte: recorte, "INDICADOR": "Indicador"},
        text="N",
    )
    fig_rank.update_traces(texttemplate="%{text:,.0f}", textposition="inside")

fig_rank.update_layout(
    height=max(420, top_n * 24),
    showlegend=len(indicadores_sel) > 1,
    margin=dict(t=55, l=10, r=70, b=40),
    xaxis_title="Registros",
    yaxis_title="",
    legend=dict(orientation="h", yanchor="bottom", y=-0.30, x=0),
)
st.plotly_chart(fig_rank, use_container_width=True)

# ---------------------------------------------------------------------------
# Evolução mensal — top 5 unidades
# ---------------------------------------------------------------------------
st.subheader(f"Evolução Mensal — Top 5 {recorte}s")

top5_nomes = ranking.head(5)[col_recorte].tolist()
df_evol    = df_all[df_all[col_recorte].isin(top5_nomes)].copy()

if not df_evol.empty:
    df_evol["MES_DT"] = pd.to_datetime(
        df_evol["ANO_ESTATISTICA"].astype(str) + "-"
        + df_evol["MES_ESTATISTICA"].astype(str).str.zfill(2) + "-01"
    )
    group_cols = ["MES_DT", col_recorte] + (["INDICADOR"] if len(indicadores_sel) > 1 else [])
    evol = (
        df_evol.groupby(group_cols, observed=True)
        .size()
        .reset_index(name="N")
        .sort_values("MES_DT")
    )
    color_col = "INDICADOR" if len(indicadores_sel) > 1 else col_recorte
    line_dash  = col_recorte if len(indicadores_sel) > 1 else None
    fig_evol = px.line(
        evol, x="MES_DT", y="N",
        color=color_col,
        line_dash=line_dash,
        title=f"Evolução Mensal · Top 5 {recorte}s",
        labels={"N": "Registros", "MES_DT": "Mês", col_recorte: recorte, "INDICADOR": "Indicador"},
        markers=True,
    )
    fig_evol.update_layout(
        legend=dict(orientation="h", yanchor="bottom", y=-0.45, x=0),
        margin=dict(t=55, b=120),
    )
    st.plotly_chart(fig_evol, use_container_width=True)

# ---------------------------------------------------------------------------
# Tabela completa
# ---------------------------------------------------------------------------
with st.expander(f"Tabela completa — todos os {recorte}s"):
    display = rank_full.copy()
    display.columns = [recorte, "Registros"]
    display.insert(0, "#", range(1, len(display) + 1))
    st.dataframe(display, use_container_width=True, hide_index=True)
    download_buttons(display, "produtividade_ranking")
