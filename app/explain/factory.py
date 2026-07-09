"""Selects the Explainer from config (the swappable provider). Cached singleton.

`explain_provider`:
  auto     -> Gemini if a key is set, else the TemplateExplainer (so it always works)
  gemini   -> Gemini (disabled/None if no key)
  template -> TemplateExplainer
  none     -> None (explanations off)
"""

import logging

from app.config import settings
from app.explain.base import Explainer
from app.explain.template import TemplateExplainer

log = logging.getLogger("worker")

_explainer: Explainer | None = None
_resolved = False


def _build() -> Explainer | None:
    provider = (settings.explain_provider or "auto").lower()
    if provider == "none":
        return None
    if provider == "template":
        return TemplateExplainer()
    if provider in ("gemini", "auto"):
        if settings.gemini_api_key:
            try:
                from app.explain.gemini import GeminiExplainer  # lazy: only import SDK if used
                log.info("explainer: Gemini (%s)", settings.gemini_model)
                return GeminiExplainer(settings.gemini_api_key, settings.gemini_model)
            except Exception as e:
                log.warning("Gemini unavailable (%s)", e)
                return TemplateExplainer() if provider == "auto" else None
        # No key: auto degrades to the template; explicit 'gemini' disables.
        if provider == "auto":
            log.info("explainer: no GEMINI_API_KEY -> template fallback")
            return TemplateExplainer()
        log.warning("explain_provider=gemini but no GEMINI_API_KEY -> explanations disabled")
        return None
    log.warning("unknown explain_provider %r -> explanations disabled", provider)
    return None


def get_explainer() -> Explainer | None:
    global _explainer, _resolved
    if not _resolved:
        _explainer = _build()
        _resolved = True
    return _explainer


def reset_explainer() -> None:
    # For tests that change the provider/key within a process.
    global _explainer, _resolved
    _explainer, _resolved = None, False
