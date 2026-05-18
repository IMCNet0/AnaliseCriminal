# Arquitetura

## Camadas

```
┌─────────────────────────────────────────────────────────────────────┐
│                    Streamlit App (app/)                             │
│  Home · Gráficos · Séries · Rankings · Subtraídos · Produtividade  │
│  Relatório                                                          │
└───────────────▲─────────────────────────────────▲───────────────────┘
                │  @st.cache_data                 │  @st.cache_resource
                │                                 │
    data/aggregates/*.parquet           data/raw/geo/*.shp
     (leves, ≲100MB total)               (simplificados com tol. 0.0001°)
                ▲
                │  gera via pipeline/aggregate.py + aggregate_hora_dia.py
                │
     data/processed/sp_dados_criminais/ANO=.../MES=.../*.parquet
     data/processed/celulares_subtraidos/…  veiculos_…  objetos_…
                ▲
                │  gera via pipeline/ingest_*.py
                │
     data/raw/ssp/*.xlsx          ← usuário/cron baixa mensalmente
```

## Estrutura de páginas (mai/2026)

```
app/
├── appHome.py               → KPIs + mapa interativo (folium hotspot + pontos)
├── pages/
│   ├── 1_Mapa.py            → Mapa coropletico/pontos/hotspot com recorte por DP
│   ├── 2_Series_Temporais.py → STL + SARIMA + matrizes hora×dia e dia×mês
│   ├── 3_Graficos.py        → Epitâmetro de Quintiliano (Quando/Onde/Como/Quanto)
│   ├── 4_Rankings.py        → Rankings por DP e Setor Censitário + logradouros
│   ├── 5_Subtraidos.py      → Análise de celulares/veículos/objetos subtraídos
│   ├── 6_Produtividade.py   → Produtividade policial por DP
│   └── 7_Relatorio.py       → Exportação HTML e PDF com todos os indicadores
└── lib/
    ├── branding.py          → Logo na sidebar, header de página
    ├── filters.py           → GlobalFilters dataclass, sidebar_filters(), mask_date/dp/natureza
    ├── data.py              → Loaders cacheados para todos os agregados
    ├── geo.py               → Carregamento de GeoJSONs, spatial helpers
    ├── map_builder.py       → Orquestrador folium (coroplético, pontos, hotspot)
    ├── stats.py             → STL, SARIMA, outlier detection
    ├── downloads.py         → download_buttons() para CSV/JSON com metadata
    └── report.py            → gather(), build_figures(), render_html(), render_pdf()
```

## Módulo de Relatório (`app/lib/report.py`)

O relatório é o único componente que **agrega todos os indicadores** em um único artefato exportável. Arquitetura interna em quatro estágios:

### 1. `gather(f: GlobalFilters) → dict`

Coleta e filtra dados de todas as fontes para os filtros ativos:

| Chave | Fonte | Filtro DP |
|---|---|---|
| `df_f` | `serie_dp()` — agregado por DP | Sim |
| `dp_f` | cruzamento com `por_dp()` | Sim |
| `dp_rank` | top-15 DPs (DP do filtro sempre 1ª) | — |
| `dp_rank_nat` | dp_f × top DPs, por natureza | Por DpGeoDes |
| `mhd_f` | `matriz_hora_dia()` | Sim |
| `tlp_f` | `subtraidos_tipolocal_periodo()` | Sim (DpGeoCod disponível) |
| `n_via_publica` | derivado de `tlp_f` | — |
| `total_subtraidos` | derivado de `tlp_f` | — |
| `cond_f` | `serie_conduta()` | Não (sem DpGeoCod) |
| `log_f` | `logradouro_ranking()` | **Omitido quando dp_cod ativo** |
| `nat_counts` | contagem por natureza | Sim |
| `total_periodo` / `total_ultimo_ano` / `delta_yoy` | série de estado | — |

### 2. `build_figures(d, calor_radius, calor_opacity) → dict`

Constrói todas as visualizações Plotly. Figuras geradas:

| Chave | Tipo | Descrição |
|---|---|---|
| `serie_overview` | Subplots 1×2 | Área empilhada + linhas por natureza (spline, quinzena) |
| `evol_anual` | Barras empilhadas | Comparativo anual por natureza |
| `top_naturezas` | Barras horizontais | Ranking de naturezas |
| `yoy` | Barras | Comparação interanual (YoY) |
| `ranking_dp` | Barras horiz. empilhadas | Top DPs por natureza; DP do filtro destac. com shape+annotation |
| `mapa_calor` | Folium HeatMap → PNG | Hotspot de densidade com raio/opacidade configuráveis |
| `matriz` | Heatmap px.imshow | Dia da semana × faixa horária |
| `matriz_dia_mes` | Heatmap px.imshow | Dia do mês × faixa horária |
| `quando_periodo` | Barras empilhadas | Período do dia × natureza |
| `quando_dia_semana` | Barras empilhadas | Dia da semana × natureza |
| `onde_tipo_local` | Barras horiz. | Tipo de local (exceto Via Pública) |
| `onde_local_periodo_heat` | Heatmap | Local × período do dia |
| `como_conduta` | Barras horiz. | Conduta criminal (exceto "Outros") |
| `como_conduta_nat_heat` | Heatmap | Conduta × natureza |
| `logradouro_ranking` | Barras horiz. empilhadas | Top-20 logradouros (top-5 RUBRICA, resto → "Outros") |

### 3. `render_html(f, d, figs, insights) → str`

Gera HTML standalone com CDN Plotly (interativo no navegador). Inclui:
- Bloco de KPIs (total, YoY, naturezas, escopo).
- Bloco de KPI "Via Pública" (n_via_publica, %, demais locais) quando `total_subtraidos > 0`.
- Uma seção `<div>` com título H3 + `plotly_json` para cada figura disponível.
- Seção de insights analíticos (texto livre gerado por IA ou regras).

### 4. `render_pdf(f, d, figs, insights, on_progress) → bytes`

Gera PDF com imagens estáticas via **kaleido** (PNG) + **fpdf2** (montagem).
- `_FIG_DIMS` define largura × altura em px para cada figura (proporções A4 landscape).
- Callback `on_progress(step, total, label)` alimenta a barra de progresso na UI.
- Requer: `pip install -r requirements-local.txt` (kaleido + fpdf2 + Pillow).

## Fontes de dados / agregados

```
data/aggregates/
├── serie_estado.parquet           → série mensal estadual (ANO, MES, NATUREZA, N)
├── por_dp.parquet                 → ANO, MES, DpGeoCod, DpGeoDes, NATUREZA, N
├── por_setor.parquet              → ANO, MES, sc_cod, NATUREZA, N
├── por_bairro_subtraidos.parquet  → LOGRADOURO, BAIRRO, FONTE, RUBRICA, N  [sem DpGeoCod]
├── cubo_natureza.parquet          → ANO, MES, NATUREZA, N (estadual)
├── serie_conduta.parquet          → ANO, MES, NATUREZA, DESCR_CONDUTA, N
├── matriz_hora_dia.parquet        → ANO, MES, NATUREZA, FAIXA_HORA, DIA_SEMANA, DESC_PERIODO, N
└── subtraidos_tipolocal_periodo.parquet → ANO, MES, DpGeoCod, DESCR_TIPOLOCAL, DESCR_PERIODO, N
```

**Nota:** `por_bairro_subtraidos.parquet` não tem `DpGeoCod` — impossível filtrar por delegacia nessa fonte. O ranking de logradouros é omitido automaticamente quando um recorte de DP está ativo.

## Loaders principais (`app/lib/data.py`)

| Função | Arquivo | Observações |
|---|---|---|
| `serie_estado()` | `serie_estado.parquet` | Usado em KPIs e YoY |
| `por_dp()` | `por_dp.parquet` | Normaliza DpGeoCod via `_norm_dp_cod()` |
| `dp_options()` | `por_dp.parquet` | Retorna lista com `DpGeoCod` normalizado |
| `matriz_hora_dia()` | `matriz_hora_dia.parquet` | Reconstrói coluna DATA pra `mask_date()` |
| `subtraidos_tipolocal_periodo()` | `subtraidos_tipolocal_periodo.parquet` | Tem DpGeoCod |
| `serie_conduta()` | `serie_conduta.parquet` | Sem DpGeoCod |
| `logradouro_ranking()` | `por_bairro_subtraidos.parquet` | Sem DpGeoCod — ver nota acima |
| `pontos(ano, mes, nat, dp_cod)` | `processed_full/` ou `processed_sample/` | Prefere base completa; filtra por DP via sjoin com `DP.json` |

## Fluxo

1. **Ingestão**: `pipeline/ingest_sp_dados_criminais.py` e `pipeline/ingest_subtraidos.py`.
   Lê os `.xlsx` em streaming, normaliza colunas, trata `"NULL"`, valida coordenadas
   dentro de SP, particiona por ano/mês em Parquet.
2. **Agregação + spatial join**: `pipeline/aggregate.py` + `pipeline/aggregate_hora_dia.py`.
   Carrega os shapefiles, faz point-in-polygon e escreve tabelas agregadas pré-calculadas.
3. **Amostra**: `pipeline/build_sample.py` — 5k pontos/mês com `DpGeoCod` via sjoin.
4. **App Streamlit**: lê os agregados via `@st.cache_data(ttl=3600)`. Para drill-down
   no mapa de pontos, faz *lazy-load* da partição `ANO=X/MES=Y` direto do Parquet.

## Decisões-chave

| Decisão | Motivo |
|---|---|
| Parquet particionado | Leitura seletiva via filtros, sem carregar tudo |
| `@st.cache_data` com TTL 1h | Recompila na troca de filtros raros, mas mantém fluidez |
| `@st.cache_resource` para GeoDataFrames | Objetos não hasheáveis → compartilhados entre sessões |
| Simplificação topológica de shapefiles | Renderização fluida mesmo em setor censitário (>30k polígonos) |
| Agregados pré-calculados | Streamlit Cloud tem 1GB RAM — evita carregar os ~50M pontos originais |
| Pontos amostrados (max 50k) | Navegadores não renderizam bem mais do que isso em WebGL |
| `logradouro_ranking` omitido com filtro DP | Fonte `por_bairro_subtraidos.parquet` não tem DpGeoCod |
| DP pinada no topo do ranking | Comparação imediata: usuário vê a DP do recorte vs. demais |
| `serie_overview` como painel duplo | Tendência e evolução na mesma figura — economiza espaço e mantém contexto |

## Ciclo de atualização mensal

```
1. Baixar os .xlsx mais recentes da SSP-SP → data/raw/ssp/
2. python pipeline/run_all.py          # ingestão + todos os agregados
   # ou: python pipeline/update_2026.py  # apenas arquivos *_2026.xlsx
3. git add data/aggregates data/processed_sample
4. git commit -m "Atualização mensal - <YYYY-MM>"
5. git push   # Streamlit Cloud redeploy automático
```

Raw `.xlsx` **não** vão para o git (pesados demais). Processed *point-level*
Parquet (`processed_full/`) também fica local — apenas a amostra (`processed_sample/`) é commitada.
