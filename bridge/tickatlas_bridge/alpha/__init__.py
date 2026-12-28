"""QR Alpha multi-grid runtime, L3 Maker simulator, diagnostics, batch runner, and session store."""

from .batch import run_batch_alpha
from .diagnostics import compare_factors_ab, diagnose_factor
from .grids import VALID_GRIDS, FeatureGrid, build_feature_grid
from .maker_sim import simulate_maker_fills
from .runtime import ALPHA_TEMPLATES, CausalOps, evaluate_alpha_formula, export_factor_module
from .store import FactorRecord, ResearchSession, SessionStore

__all__ = [
    "ALPHA_TEMPLATES",
    "VALID_GRIDS",
    "CausalOps",
    "FactorRecord",
    "FeatureGrid",
    "ResearchSession",
    "SessionStore",
    "build_feature_grid",
    "compare_factors_ab",
    "diagnose_factor",
    "evaluate_alpha_formula",
    "export_factor_module",
    "run_batch_alpha",
    "simulate_maker_fills",
]
