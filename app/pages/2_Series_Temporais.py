"""Séries temporais: evolução mensal (top 5 indicadores) + STL + previsão + matriz hora×dia.

Pedidos desta rodada (abr/2026):
  • Primeiro gráfico: **uma linha para cada um dos 5 maiores indicadores** no
    período filtrado (substitui a linha única "Observado" anterior).
  • Nova matriz temática: **Dia da Semana × Faixa Hora** (Manhã/Tarde/Noite),
    com filtro por Descrição do Período (DESC_PERIODO da SSP). Requer o
    agregado ``matriz_hora_dia.parquet`` — rode
    ``python pipeline/aggregate_hora_dia.py`` depois do run_all.py.
"""
from __future__ import annotations

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import calendar
import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from lib.branding import apply_brand, header
from lib.filters import sidebar_filters, sidebar_footer
from lib import data, stats
from lib.downloads import download_buttons

apply_brand("Séries Temporais · Portal de Análise Criminal")
header("Séries Temporais · SP-Capital",
       "Evolução, sazonalidade, previsão e matrizes temáticas (Cidade de São Paulo)")


# ---------------------------------------------------------------------------
# Helpers reutilizáveis nas matrizes temáticas
# ---------------------------------------------------------------------------
def _render_hora_dia(mhd_sub: pd.DataFrame, chart_key: str) -> pd.DataFrame:
    """Heatmap Dia da Semana × Faixa Hora + tabela de percentuais.

    Retorna pivot_pct (usado externamente para download). Devolve DataFrame
    vazio quando não há dados.
    """
    DIAS = [
        "1.DOMINGO", "2.SEGUNDA-FEIRA", "3.TERÇA-FEIRA",
        "4.QUARTA-FEIRA", "5.QUINTA-FEIRA", "6.SEXTA-FEIRA", "7.SÁBADO",
    ]
    FAIXAS = ["00:00", "00:01–06:00", "06:01–12:00", "12:01–18:00", "18:01–23:59"]
    pivot_cnt = (
        mhd_sub.groupby(["FAIXA_HORA", "DIA_SEMANA"], observed=True)["N"].sum()
        .reset_index()
        .pivot(index="FAIXA_HORA", columns="DIA_SEMANA", values="N")
        .reindex(index=FAIXAS, columns=DIAS).fillna(0).astype(int)
    )
    total = int(pivot_cnt.values.sum())
    if total == 0:
        st.warning("Sem dados para esta natureza após aplicar os filtros.")
        return pd.DataFrame()
    pivot_pct = (pivot_cnt / total * 100.0).round(2)
    total_por_faixa = pivot_pct.sum(axis=1).round(2)
    total_por_dia   = pivot_pct.sum(axis=0).round(2)
    texto_pct = pivot_pct.map(lambda v: f"{v:.2f}%".replace(".", ",")).values
    fig_hm = px.imshow(
        pivot_pct.values,
        x=list(pivot_pct.columns), y=list(pivot_pct.index),
        color_continuous_scale="YlOrRd", aspect="auto",
        labels=dict(x="Dia da semana", y="Faixa de hora", color="% do total"),
    )
    fig_hm.update_traces(
        text=texto_pct, texttemplate="%{text}",
        textfont=dict(size=15),
        hovertemplate="Dia: %{x}<br>Faixa: %{y}<br>Participação: %{text}<extra></extra>",
    )
    fig_hm.update_layout(
        height=420, margin=dict(l=10, r=10, t=10, b=10),
        coloraxis_colorbar=dict(title="%"),
    )
    fig_hm.update_xaxes(
        side="top", tickangle=0,
        tickmode="array",
        tickvals=list(range(len(pivot_pct.columns))),
        ticktext=[f"<b>{c}</b>" for c in pivot_pct.columns],
    )
    fig_hm.update_yaxes(
        tickmode="array",
        tickvals=list(range(len(pivot_pct.index))),
        ticktext=[f"<b>{c}</b>" for c in pivot_pct.index],
    )
    st.plotly_chart(fig_hm, use_container_width=True, key=chart_key)
    with st.expander("Tabela de percentuais (linha + coluna Total)", expanded=True):
        tabela = pivot_pct.copy()
        tabela["Total"] = total_por_faixa
        tabela.loc["Total"] = list(total_por_dia) + [round(float(total_por_faixa.sum()), 2)]
        st.dataframe(
            tabela.map(lambda v: f"{v:.2f}%".replace(".", ",")),
            use_container_width=True,
        )
    return pivot_pct


def _render_dia_mes_heatmap(
    df_sub: pd.DataFrame,
    chart_key: str,
    ano: int | None = None,
    mes: int | None = None,
) -> None:
    """Heatmap Faixa Hora (linhas) × Dia do Mês 1-31 (colunas).

    Quando ano/mes são informados, realça sábados (azul claro) e domingos
    (azul médio) com retângulos verticais e anotação no rótulo do eixo.
    """
    FAIXAS = ["00:00", "00:01–06:00", "06:01–12:00", "12:01–18:00", "18:01–23:59"]
    pivot = (
        df_sub.groupby(["DIA_MES", "FAIXA_HORA"], observed=True)["N"].sum()
        .reset_index()
        .pivot(index="FAIXA_HORA", columns="DIA_MES", values="N")
        .reindex(index=FAIXAS, columns=range(1, 32))
        .fillna(0).astype(int)
    )
    total = int(pivot.values.sum())
    if total == 0:
        st.warning("Sem dados para este filtro.")
        return
    fig = px.imshow(
        pivot.values,
        x=[str(d) for d in range(1, 32)],
        y=FAIXAS,
        color_continuous_scale="YlOrRd",
        aspect="auto",
        text_auto=True,
        labels=dict(x="Dia do mês", y="Faixa de hora", color="Ocorrências"),
    )
    fig.update_traces(
        textfont=dict(size=14),
        hovertemplate="Faixa %{y} · Dia %{x}<br>Ocorrências: %{z}<extra></extra>",
    )

    # Calcula realce de fins de semana quando ano/mes são fornecidos
    tick_labels: list[str] = []
    shapes: list[dict] = []
    for d in range(1, 32):
        try:
            wd = calendar.weekday(ano, mes, d) if (ano and mes) else -1
        except ValueError:
            wd = -1
        x_pos = d - 1  # imshow posiciona dia d no índice d-1
        if wd == 5:  # sábado
            tick_labels.append(f"<b>{d}<br>sáb</b>")
            shapes.append(dict(
                type="rect", xref="x", yref="y",
                x0=x_pos - 0.5, x1=x_pos + 0.5,
                y0=-0.5, y1=len(FAIXAS) - 0.5,
                fillcolor="rgba(147, 197, 253, 0.30)",
                line=dict(color="rgba(59, 130, 246, 0.45)", width=1),
                layer="above",
            ))
        elif wd == 6:  # domingo
            tick_labels.append(f"<b>{d}<br>dom</b>")
            shapes.append(dict(
                type="rect", xref="x", yref="y",
                x0=x_pos - 0.5, x1=x_pos + 0.5,
                y0=-0.5, y1=len(FAIXAS) - 0.5,
                fillcolor="rgba(99, 102, 241, 0.20)",
                line=dict(color="rgba(99, 102, 241, 0.45)", width=1),
                layer="above",
            ))
        else:
            tick_labels.append(f"<b>{d}</b>")

    fig.update_layout(
        height=320,
        margin=dict(l=10, r=10, t=10, b=10),
        coloraxis_colorbar=dict(title="N"),
        shapes=shapes,
    )
    fig.update_xaxes(
        side="top",
        tickmode="array",
        tickvals=list(range(31)),
        ticktext=tick_labels,
    )
    fig.update_yaxes(
        tickmode="array",
        tickvals=list(range(len(FAIXAS))),
        ticktext=[f"<b>{fx}</b>" for fx in FAIXAS],
    )
    st.plotly_chart(fig, use_container_width=True, key=chart_key)
    with st.expander("Tabela de contagens brutas"):
        pivot.columns.name = "Dia"
        st.dataframe(pivot, use_container_width=True)

f = sidebar_filters()
sidebar_footer()

# serie_contextual troca serie_estado por por_dp-filtrado quando uma DP
# está selecionada na sidebar — top 5, STL e previsão passam a ser da DP.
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
            f"Sem dados para **{f.dp_des}**. Tente outra DP ou volte "
            f"pra **Todos os DPs** na sidebar."
        )
    else:
        st.info("Rode `python pipeline/run_all.py` para gerar os agregados.")
    st.stop()

if f.dp_cod:
    st.info(
        f"🏛️ **Escopo ativo:** Delegacia `{f.dp_des}`.",
        icon="🏛️",
    )

mask = f.mask_date(serie) & f.mask_natureza(serie)
serie_f = serie.loc[mask]


# =========================================================================
# 1) Evolução mensal — até 5 indicadores
# =========================================================================
rank = (
    serie_f.groupby("NATUREZA_APURADA")["N"].sum()
    .sort_values(ascending=False).head(5)
)
top5 = rank.index.tolist()

c1, c2 = st.columns([3, 2])

with c1:
    st.subheader("Evolução mensal")
    if f.naturezas and len(f.naturezas) > 5:
        st.caption(
            f"ℹ️ Você selecionou **{len(f.naturezas)} indicadores** — o gráfico exibe "
            f"os **5 de maior volume** no período. Reduza a seleção para visualizar "
            f"outros indicadores."
        )
    if not top5:
        st.info("Sem dados no período filtrado.")
        ts_total = pd.Series(dtype="float64")
    else:
        serie_top = (
            serie_f[serie_f["NATUREZA_APURADA"].isin(top5)]
            .groupby(["DATA", "NATUREZA_APURADA"], observed=True)["N"]
            .sum().reset_index().sort_values("DATA")
        )
        # Força a ordem das categorias no eixo/legenda pela posição no rank
        # (1º = maior total) — assim as cores mapeiam coerentemente.
        serie_top["NATUREZA_APURADA"] = pd.Categorical(
            serie_top["NATUREZA_APURADA"], categories=top5, ordered=True,
        )

        n_meses = serie_top["DATA"].nunique()
        if n_meses <= 1:
            # Com 1 único mês, plotly não renderiza linha (precisa de ≥2 pontos
            # no eixo X). Mostramos barras comparativas + aviso sobre ampliar
            # o período. Esse caso é comum agora que o default é "último mês
            # com dado" (rodada abr/2026).
            st.info(
                "📅 O período filtrado contém **apenas 1 mês** — linhas "
                "temporais precisam de pelo menos 2 meses para renderizar. "
                "Mostrando comparativo em barras; amplie o período na "
                "sidebar para ver a evolução como linha."
            )
            fig = px.bar(
                serie_top, x="NATUREZA_APURADA", y="N",
                color="NATUREZA_APURADA",
                color_discrete_sequence=px.colors.qualitative.Set2,
                labels={"NATUREZA_APURADA": "Indicador", "N": "Ocorrências"},
                text="N",
            )
            fig.update_traces(texttemplate="%{text:,}", textposition="outside")
            fig.update_layout(showlegend=False)
        else:
            # Agrega em décadas de 10 dias usando dia_mes (dias 1-10, 11-20, 21-31)
            _dm_ev = data.dia_mes()
            if not _dm_ev.empty:
                _dm_mask = f.mask_date(_dm_ev) & f.mask_natureza(_dm_ev) & f.mask_dp(_dm_ev)
                _dm_top = _dm_ev.loc[_dm_mask]
                _dm_top = _dm_top[_dm_top["NATUREZA_APURADA"].isin(top5)].copy()
            else:
                _dm_top = pd.DataFrame()

            if not _dm_top.empty:
                _dm_top["_dec"] = _dm_top["DIA_MES"].apply(
                    lambda d: 1 if d <= 10 else (11 if d <= 20 else 21)
                )
                _dm_top["DATA"] = pd.to_datetime(
                    _dm_top["ANO"].astype(str) + "-"
                    + _dm_top["MES"].astype(str).str.zfill(2) + "-"
                    + _dm_top["_dec"].astype(str).str.zfill(2),
                    errors="coerce",
                )
                plot_data = (
                    _dm_top.groupby(["DATA", "NATUREZA_APURADA"], observed=True)["N"]
                    .sum().reset_index().sort_values("DATA")
                )
                plot_data["NATUREZA_APURADA"] = pd.Categorical(
                    plot_data["NATUREZA_APURADA"], categories=top5, ordered=True,
                )
                x_label = "Década (10 dias)"
            else:
                plot_data = serie_top
                x_label = "Mês"

            pal = px.colors.qualitative.Set2
            fig = px.line(
                plot_data, x="DATA", y="N", color="NATUREZA_APURADA",
                color_discrete_sequence=pal,
                labels={"DATA": x_label, "N": "Ocorrências",
                        "NATUREZA_APURADA": "Indicador"},
                markers=True,
            )
            fig.update_traces(
                mode="lines+markers",
                connectgaps=True,
                line=dict(width=2.5, shape="spline", smoothing=1.3),
                marker=dict(size=5),
            )
            # Linha de tendência linear por indicador (cor + linha pontilhada)
            for i, nat in enumerate(top5):
                nat_d = (
                    plot_data[plot_data["NATUREZA_APURADA"] == nat]
                    .sort_values("DATA").dropna(subset=["DATA"])
                )
                if len(nat_d) < 2:
                    continue
                x_num = np.arange(len(nat_d))
                coef = np.polyfit(x_num, nat_d["N"].values, 1)
                fig.add_scatter(
                    x=nat_d["DATA"],
                    y=np.polyval(coef, x_num),
                    mode="lines",
                    name=f"Tend. {nat[:28]}",
                    line=dict(color=pal[i % len(pal)], width=1.5, dash="dot"),
                    showlegend=True,
                )
            fig.update_xaxes(dtick=10 * 24 * 60 * 60 * 1000, tickformat="%d/%m/%Y")
        fig.update_layout(
            height=420, margin=dict(l=10, r=10, t=10, b=10),
            yaxis_title="Ocorrências", xaxis_title=None,
            legend=dict(orientation="h", y=-0.25, x=0,
                        title=dict(text="<b>Indicador</b>")),
        )
        st.plotly_chart(fig, use_container_width=True)

        # Série agregada (soma dos 5) → alimenta STL + previsão abaixo.
        ts_total = (
            serie_top.groupby("DATA")["N"].sum().sort_index().rename("ocorrencias")
        )
        ts_total.index.name = "DATA"

with c2:
    st.markdown("#### Estatísticas (soma dos top 5)")
    ts = ts_total if 'ts_total' in locals() else pd.Series(dtype="float64")
    if ts.empty:
        st.caption("—")
    else:
        st.metric("Média mensal", f"{ts.mean():,.0f}".replace(",", "."))
        st.metric("Desvio-padrão", f"{ts.std():,.0f}".replace(",", "."))
        st.metric("Máximo mensal", f"{ts.max():,.0f}".replace(",", "."))
        st.metric("Mínimo mensal", f"{ts.min():,.0f}".replace(",", "."))


# =========================================================================
# 2) Decomposição STL — série estendida até data_fim (automático)
# =========================================================================
st.divider()
st.subheader("Decomposição STL (tendência + sazonalidade + resíduo)")

# Estratégia: usa data_fim como âncora e pega TODA a série disponível até
# essa data (sem corte de data_ini). Assim o STL sempre tem o máximo de
# observações possível, independente do filtro de período da sidebar.
# O período selecionado pelo usuário é realçado no gráfico.
STL_PERIOD = 12      # sazonalidade mensal
STL_MIN_OBS = STL_PERIOD * 2   # mínimo absoluto = 24 meses

# Monta série STL: natureza filtrada, sem corte de data inicial, até data_fim
_stl_serie = serie.loc[f.mask_natureza(serie)].copy()
if "DATA" not in _stl_serie.columns:
    if {"ANO", "MES"}.issubset(_stl_serie.columns):
        _stl_serie["DATA"] = pd.to_datetime(
            _stl_serie["ANO"].astype("Int64").astype("string") + "-"
            + _stl_serie["MES"].astype("Int64").astype("string").str.zfill(2) + "-01",
            errors="coerce",
        )

_stl_serie = _stl_serie[_stl_serie["DATA"] <= pd.Timestamp(f.data_fim)]

if top5:
    _stl_top = _stl_serie[_stl_serie["NATUREZA_APURADA"].isin(top5)]
else:
    _stl_top = _stl_serie

ts_stl: pd.Series = (
    _stl_top.groupby("DATA")["N"].sum().sort_index().rename("ocorrencias")
)
ts_stl.index.name = "DATA"

n_meses_stl = len(ts_stl)

if ts_stl.empty:
    st.info("Sem série para decompor.")
elif n_meses_stl < STL_MIN_OBS:
    st.info(
        f"A série disponível até **{f.data_fim.strftime('%d/%m/%Y')}** tem "
        f"**{n_meses_stl} mês(es)** — são necessários pelo menos "
        f"**{STL_MIN_OBS} meses** para decomposição STL (período=12). "
        f"Adicione mais dados históricos para habilitar esta análise."
    )
else:
    try:
        decomp = stats.stl_decompose(ts_stl, period=STL_PERIOD, robust=True)
        decomp = decomp.round(2)

        # Janela selecionada pelo usuário (para realce)
        _ini_ts = pd.Timestamp(f.data_ini)
        _fim_ts = pd.Timestamp(f.data_fim)
        _stl_inicio = ts_stl.index.min()

        fig2 = go.Figure()

        # Faixa de realce do período selecionado pelo usuário
        if _ini_ts > _stl_inicio:
            fig2.add_vrect(
                x0=_ini_ts, x1=_fim_ts,
                fillcolor="rgba(200, 16, 46, 0.08)",
                line_width=0,
                annotation_text="Período selecionado",
                annotation_position="top left",
                annotation_font_size=11,
            )

        for col, color, dash in [
            ("observed", "#1f4e79", "solid"),
            ("trend",    "#c8102e", "solid"),
            ("seasonal", "#2ca02c", "dot"),
            ("resid",    "#7f7f7f", "dash"),
        ]:
            fig2.add_scatter(
                x=decomp.index, y=decomp[col],
                name={"observed": "Observado", "trend": "Tendência",
                      "seasonal": "Sazonalidade", "resid": "Resíduo"}[col],
                mode="lines",
                line=dict(color=color, dash=dash, width=2 if col != "resid" else 1),
                hovertemplate="%{x|%b/%Y}<br>%{fullData.name}: %{y:.2f}<extra></extra>",
            )

        fig2.update_layout(
            height=440,
            margin=dict(l=10, r=10, t=45, b=10),
            yaxis=dict(tickformat=".2f"),
            legend=dict(orientation="h", y=-0.15, x=0),
            title=dict(
                text=(
                    f"STL · {n_meses_stl} meses de dados "
                    f"({ts_stl.index.min().strftime('%b/%Y')} → "
                    f"{ts_stl.index.max().strftime('%b/%Y')})"
                ),
                font=dict(size=13),
            ),
        )
        st.plotly_chart(fig2, use_container_width=True)

        if _ini_ts > _stl_inicio:
            st.caption(
                f"ℹ️ O STL usa **{n_meses_stl} meses** de histórico "
                f"({ts_stl.index.min().strftime('%b/%Y')} → "
                f"{ts_stl.index.max().strftime('%b/%Y')}) com "
                f"**{f.data_fim.strftime('%d/%m/%Y')} como data final**. "
                f"A faixa sombreada indica o período selecionado na sidebar "
                f"({f.data_ini.strftime('%d/%m/%Y')} → {f.data_fim.strftime('%d/%m/%Y')})."
            )

    except Exception as e:
        st.warning(f"STL falhou: {e}")


# =========================================================================
# 3) Previsão (SARIMA ou Prophet)
# =========================================================================
# Mesma lógica do STL: usa toda a série disponível até data_fim como base.
# ts_stl já foi construída acima com esse critério — reaproveitamos.
st.divider()
st.subheader("Previsão")
_metodos = (["Prophet", "SARIMA"] if stats.prophet_available() else ["SARIMA"])
c1, c2, c3 = st.columns(3)
metodo = c1.selectbox("Método", _metodos)
horizon = c2.slider("Horizonte (meses)", 3, 24, 12)
run = c3.button("Gerar previsão", use_container_width=True)
if "Prophet" not in _metodos:
    st.caption("_Prophet indisponível em produção (economia de memória). SARIMA oferece precisão comparável pra série mensal._")

n_meses_fc = len(ts_stl) if "ts_stl" in dir() else 0

if run:
    if n_meses_fc < STL_MIN_OBS:
        st.info(
            f"A série disponível até **{f.data_fim.strftime('%d/%m/%Y')}** tem "
            f"**{n_meses_fc} mês(es)** — são necessários pelo menos "
            f"**{STL_MIN_OBS} meses** para previsão. "
            f"Adicione mais dados históricos para habilitar esta análise."
        )
    else:
        try:
            if metodo == "Prophet":
                fc = stats.forecast_prophet(ts_stl, horizon=horizon)
            else:
                fc = stats.forecast_arima(ts_stl, horizon=horizon)

            fig3 = go.Figure()

            # Histórico completo (mesma base do STL)
            fig3.add_scatter(
                x=ts_stl.index, y=ts_stl.values,
                name="Histórico", mode="lines",
                line=dict(color="#1f4e79", width=2),
                hovertemplate="%{x|%b/%Y}<br>Observado: %{y:,.0f}<extra></extra>",
            )

            # Faixa de realce do período selecionado pelo usuário
            _ini_fc = pd.Timestamp(f.data_ini)
            _inicio_fc = ts_stl.index.min()
            if _ini_fc > _inicio_fc:
                fig3.add_vrect(
                    x0=_ini_fc, x1=pd.Timestamp(f.data_fim),
                    fillcolor="rgba(200, 16, 46, 0.08)",
                    line_width=0,
                    annotation_text="Período selecionado",
                    annotation_position="top left",
                    annotation_font_size=11,
                )

            # IC 95% como banda preenchida
            fig3.add_scatter(
                x=list(fc.index) + list(fc.index[::-1]),
                y=list(fc["yhat_upper"]) + list(fc["yhat_lower"][::-1]),
                fill="toself",
                fillcolor="rgba(200, 16, 46, 0.12)",
                line=dict(color="rgba(0,0,0,0)"),
                name="IC 95%",
                hoverinfo="skip",
            )
            fig3.add_scatter(
                x=fc.index, y=fc["yhat"],
                name="Previsão", mode="lines",
                line=dict(color="#c8102e", width=2.5),
                hovertemplate="%{x|%b/%Y}<br>Previsão: %{y:,.0f}<extra></extra>",
            )

            fig3.update_layout(
                height=440,
                margin=dict(l=10, r=10, t=45, b=10),
                legend=dict(orientation="h", y=-0.15, x=0),
                title=dict(
                    text=(
                        f"{metodo} · base: {n_meses_fc} meses "
                        f"({ts_stl.index.min().strftime('%b/%Y')} → "
                        f"{ts_stl.index.max().strftime('%b/%Y')}) · "
                        f"horizonte: {horizon} meses"
                    ),
                    font=dict(size=13),
                ),
                yaxis_title="Ocorrências",
                xaxis_title=None,
            )
            st.plotly_chart(fig3, use_container_width=True)
            st.caption(
                f"ℹ️ A previsão parte de **{f.data_fim.strftime('%b/%Y')}** (data final selecionada) "
                f"usando **{n_meses_fc} meses** de histórico como base de treinamento."
            )

            download_buttons(
                fc.reset_index(),
                basename=f"previsao_{metodo.lower()}",
                meta={
                    "metodo": metodo,
                    "horizonte": horizon,
                    "base_inicio": ts_stl.index.min().strftime("%Y-%m"),
                    "base_fim": ts_stl.index.max().strftime("%Y-%m"),
                },
            )
        except Exception as e:
            st.error(f"Previsão falhou: {e}")


# =========================================================================
# 4) Matriz temática — Dia da Semana × Faixa Hora (× Descrição do Período)
#    Quando ≥2 naturezas filtradas → uma aba por natureza.
# =========================================================================
st.divider()
st.subheader("Matriz temática — Dia da Semana × Faixa Hora")
st.caption(
    "Heatmap do volume de ocorrências cruzando o **dia da semana** com a "
    "**faixa do dia** (00:01–06:00 · 06:01–12:00 · 12:01–18:00 · 18:01–23:59). "
    "Quando múltiplas naturezas estão selecionadas, cada aba mostra uma natureza. "
    "Use o filtro de *Descrição do Período* (categoria da SSP) para fatiar a matriz."
)

mhd = data.matriz_hora_dia()
if mhd.empty:
    st.info(
        "ℹ️ Agregado `matriz_hora_dia.parquet` não encontrado. Rode "
        "`python pipeline/aggregate_hora_dia.py` depois do `run_all.py` para gerá-lo."
    )
else:
    if f.condutas:
        st.caption("ℹ️ Filtro Conduta não disponível nesta matriz — exibindo todas as condutas.")
    m_mask = f.mask_date(mhd) & f.mask_natureza(mhd) & f.mask_dp(mhd)
    mhd_f = mhd.loc[m_mask].copy()

    periodos = sorted(mhd_f["DESC_PERIODO"].dropna().astype(str).unique().tolist())
    sel_periodos = st.multiselect(
        "Descrição do Período (opcional — vazio = todos)",
        periodos, default=[],
        help="Classificação da SSP baseada no depoimento da vítima. Quando vazio, "
             "somamos todas as categorias.",
        key="matriz_sel_periodos",
    )
    if sel_periodos:
        mhd_f = mhd_f[mhd_f["DESC_PERIODO"].isin(sel_periodos)]

    if mhd_f.empty:
        st.warning("Sem dados na matriz após aplicar os filtros.")
    else:
        # Naturezas presentes no subconjunto filtrado (preserva ordem da seleção).
        nats_mhd = [n for n in (f.naturezas or []) if n in mhd_f["NATUREZA_APURADA"].unique()]

        if len(nats_mhd) >= 2:
            # Uma aba por natureza
            tabs_hd = st.tabs([n[:45] for n in nats_mhd])
            all_pivots: dict[str, pd.DataFrame] = {}
            for tab, nat in zip(tabs_hd, nats_mhd):
                with tab:
                    pv = _render_hora_dia(
                        mhd_f[mhd_f["NATUREZA_APURADA"] == nat],
                        chart_key=f"hd_{nat}",
                    )
                    if not pv.empty:
                        all_pivots[nat] = pv
        else:
            pv = _render_hora_dia(mhd_f, chart_key="hd_all")
            all_pivots = {"total": pv} if not pv.empty else {}

        # Expander com dados brutos por DESC_PERIODO (todas as naturezas)
        with st.expander("Matriz por Descrição do Período (contagens brutas)"):
            _DIAS_ORD = [
                "1.DOMINGO", "2.SEGUNDA-FEIRA", "3.TERÇA-FEIRA",
                "4.QUARTA-FEIRA", "5.QUINTA-FEIRA", "6.SEXTA-FEIRA", "7.SÁBADO",
            ]
            _FAIXAS_ORD = ["00:00", "00:01–06:00", "06:01–12:00", "12:01–18:00", "18:01–23:59"]
            facet = (
                mhd_f.groupby(["DESC_PERIODO", "FAIXA_HORA", "DIA_SEMANA"],
                              observed=True)["N"].sum().reset_index()
            )
            facet["DIA_SEMANA"] = pd.Categorical(facet["DIA_SEMANA"], _DIAS_ORD, ordered=True)
            facet["FAIXA_HORA"] = pd.Categorical(facet["FAIXA_HORA"], _FAIXAS_ORD, ordered=True)
            st.dataframe(
                facet.sort_values(["DESC_PERIODO", "FAIXA_HORA", "DIA_SEMANA"]),
                use_container_width=True,
            )

        if all_pivots:
            download_buttons(
                next(iter(all_pivots.values())).reset_index(),
                basename="matriz_hora_dia_pct",
                meta={
                    "data_inicio": str(f.data_ini), "data_fim": str(f.data_fim),
                    "naturezas": ", ".join(f.naturezas) if f.naturezas else "todas",
                    "periodos_desc": ", ".join(sel_periodos) if sel_periodos else "todos",
                },
            )


# =========================================================================
# 5) Matriz temática — Ocorrências por Dia do Mês  (controle deslizante)
#    Quando ≥2 naturezas filtradas → uma aba por natureza.
# =========================================================================
st.divider()
st.subheader("Matriz temática — Dia do Mês × Faixa Hora")
st.caption(
    "Heatmap cruzando o **dia do mês** (1–31) com a **faixa horária**, "
    "mostrando a contagem bruta de ocorrências em cada célula. "
    "Uma matriz é gerada para cada mês do período selecionado. "
    "Quando múltiplas naturezas estão selecionadas, cada aba mostra uma natureza. "
    "Requer `dia_mes.parquet` — rode `python pipeline/aggregate_dia_mes.py`."
)

dm_raw = data.dia_mes()
if dm_raw.empty:
    st.info(
        "ℹ️ Agregado `dia_mes.parquet` não encontrado. Rode "
        "`python pipeline/aggregate_dia_mes.py` depois do `run_all.py` para gerá-lo."
    )
else:
    if f.condutas:
        st.caption("ℹ️ Filtro Conduta não disponível nesta matriz — exibindo todas as condutas.")
    dm_mask = f.mask_date(dm_raw) & f.mask_natureza(dm_raw) & f.mask_dp(dm_raw)
    dm_f = dm_raw.loc[dm_mask].copy()

    if dm_f.empty:
        st.warning("Sem dados após aplicar os filtros.")
    else:
        meses_disp = sorted(set(
            zip(dm_f["ANO"].astype(int), dm_f["MES"].astype(int))
        ))
        nats_dm = [n for n in (f.naturezas or []) if n in dm_f["NATUREZA_APURADA"].unique()]

        for idx, (sel_ano, sel_mes_num) in enumerate(meses_disp):
            mes_label = f"{sel_mes_num:02d}/{sel_ano}"
            st.markdown(f"#### {mes_label}")
            dm_mes = dm_f[
                (dm_f["ANO"].astype(int) == sel_ano)
                & (dm_f["MES"].astype(int) == sel_mes_num)
            ]

            if len(nats_dm) >= 2:
                tabs_dm = st.tabs([n[:45] for n in nats_dm])
                for tab, nat in zip(tabs_dm, nats_dm):
                    with tab:
                        _render_dia_mes_heatmap(
                            dm_mes[dm_mes["NATUREZA_APURADA"] == nat],
                            chart_key=f"dm_{nat}_{mes_label}_{idx}",
                            ano=sel_ano, mes=sel_mes_num,
                        )
            else:
                _render_dia_mes_heatmap(
                    dm_mes, chart_key=f"dm_all_{mes_label}_{idx}",
                    ano=sel_ano, mes=sel_mes_num,
                )

            if idx < len(meses_disp) - 1:
                st.divider()
