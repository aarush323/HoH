"""Early Signal agentic engine (Wave 2B).

LangGraph HITL case workflow, LLM gateway (Groq -> Cerebras -> template
fallback), read-only What-If tools and channel executors.

Contracts: docs/LLD.md §6 (agentic engine), docs/HLD.md §3.1.
"""

from src.agentic.state import CaseState

__all__ = ["CaseState"]
