"""Criminal Quiz — chat livre sobre a base completa de dados com IA.

O usuário digita perguntas em linguagem natural e a IA responde
com base em TODA a base de dados disponivel (sem filtros de periodo,
natureza ou DP). Usa Claude (Anthropic) se ANTHROPIC_API_KEY estiver
configurada, senao Gemini (GOOGLE_API_KEY).
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import streamlit as st

from lib.branding import apply_brand, header
from lib.filters import sidebar_footer
from lib import report as rpt

apply_brand("Criminal Quiz · InsightGeoLab AI")
header(
    "Criminal Quiz · SP-Capital",
    "Perguntas em linguagem natural respondidas com base na base completa de dados",
)

sidebar_footer()

# ---------------------------------------------------------------------------
# Deteccao da IA ativa
# ---------------------------------------------------------------------------
def _has_key(name: str) -> bool:
    try:
        import streamlit as _st
        val = _st.secrets.get(name, "")
        if val and val != "COLE_SUA_CHAVE_AQUI":
            return True
    except Exception:
        pass
    return bool(os.environ.get(name))

_anthropic_key = _has_key("ANTHROPIC_API_KEY")
_gemini_key    = _has_key("GOOGLE_API_KEY")

try:
    import anthropic as _anthropic  # noqa: F401
    _anthropic_ok = True
except ImportError:
    _anthropic_ok = False

try:
    from google import genai as _genai  # noqa: F401
    _gemini_ok = True
except ImportError:
    _gemini_ok = False

_claude_active = _anthropic_key and _anthropic_ok
_gemini_active = _gemini_key    and _gemini_ok

# ---------------------------------------------------------------------------
# Banner da IA ativa
# ---------------------------------------------------------------------------
if _claude_active:
    st.success("Respondendo via **Claude Sonnet** (Anthropic).", icon="🤖")
elif _gemini_active:
    st.info("Respondendo via **Gemini Flash** (Google — gratuito).", icon="✨")
else:
    st.warning(
        "Nenhuma chave de IA configurada. "
        "Configure **ANTHROPIC_API_KEY** (Claude) ou **GOOGLE_API_KEY** (Gemini) "
        "para habilitar respostas inteligentes.",
        icon="⚠️",
    )

st.caption(
    "A IA tem acesso a **toda a base de dados** disponivel, "
    "independentemente dos filtros de periodo ou natureza."
)

st.divider()

# ---------------------------------------------------------------------------
# Carrega base completa uma unica vez por sessao
# ---------------------------------------------------------------------------
_SS_DATA = "quiz_full_data"
_SS_HIST = "quiz_history"

if _SS_DATA not in st.session_state:
    with st.spinner("Carregando base completa de dados…"):
        try:
            st.session_state[_SS_DATA] = rpt.gather_full()
        except Exception as exc:
            st.error(f"Erro ao carregar dados: {exc}")
            st.stop()

d = st.session_state[_SS_DATA]

# Resumo da base carregada
_total = d.get("total_periodo", 0)
_anos  = d.get("anos_unicos", [])
_periodo = d.get("periodo_label", "N/D")
_nats = len(d.get("nat_counts", [])) if not d["nat_counts"].empty else 0

_m1, _m2, _m3 = st.columns(3)
_m1.metric("Total de ocorrencias", f"{_total:,}".replace(",", "."))
_m2.metric("Anos disponíveis", f"{_anos[0]}–{_anos[-1]}" if len(_anos) >= 2 else str(_anos[0]) if _anos else "N/D")
_m3.metric("Naturezas distintas", str(_nats))

st.divider()

# ---------------------------------------------------------------------------
# Historico de conversa
# ---------------------------------------------------------------------------
if _SS_HIST not in st.session_state:
    st.session_state[_SS_HIST] = []

history: list[dict] = st.session_state[_SS_HIST]

if history:
    if st.button("Limpar conversa", use_container_width=False):
        st.session_state[_SS_HIST] = []
        st.rerun()

for msg in history:
    with st.chat_message(msg["role"]):
        st.markdown(msg["content"])

# ---------------------------------------------------------------------------
# Input do usuario
# ---------------------------------------------------------------------------
prompt = st.chat_input(
    "Faca uma pergunta sobre os dados criminais de Sao Paulo…",
    disabled=(_total == 0),
)

if prompt:
    with st.chat_message("user"):
        st.markdown(prompt)
    history.append({"role": "user", "content": prompt})

    with st.chat_message("assistant"):
        with st.spinner("Pensando…"):
            answer = rpt.quiz_answer(prompt, d, history[:-1])
        st.markdown(answer)

    history.append({"role": "assistant", "content": answer})
    st.session_state[_SS_HIST] = history

if not history:
    st.caption(
        "Exemplos: *Qual o indicador com maior crescimento?*"
        " · *Como foram os roubos em 2025 vs 2024?*"
        " · *Quais delegacias concentram mais ocorrencias?*"
    )
