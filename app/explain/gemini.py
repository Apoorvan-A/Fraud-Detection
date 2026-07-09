"""GeminiExplainer — the real LLM provider (Google Gemini via google-generativeai).

The SDK call is synchronous, so we run it in a thread (`asyncio.to_thread`) to keep the
worker's event loop free. The API key comes from settings (gitignored .env), never
hardcoded. Any failure here is caught by the consumer, which falls back to leaving the raw
breakdown — the explanation is an enhancement, never a dependency.
"""

import asyncio

import google.generativeai as genai

from app.explain.base import Explainer
from app.explain.prompt import build_prompt


class GeminiExplainer(Explainer):
    def __init__(self, api_key: str, model_name: str):
        genai.configure(api_key=api_key)
        # Low temperature + a token cap => concise, stable explanations.
        self._model = genai.GenerativeModel(
            model_name,
            generation_config={"max_output_tokens": 200, "temperature": 0.3},
        )

    async def explain(self, breakdown: dict) -> str:
        prompt = build_prompt(breakdown)
        resp = await asyncio.to_thread(self._model.generate_content, prompt)
        # resp.text raises if the response was blocked/empty; the consumer catches it.
        return (resp.text or "").strip()
