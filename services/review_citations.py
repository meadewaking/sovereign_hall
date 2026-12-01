"""Lossless, packet-bound source references for the final-review wire format.

The model selects text already shown to it; it cannot generate the quotation
that will be counted as evidence. The ordinary review validator still owns
schema, unique evidence, policy and investment checks after expansion.
"""
from __future__ import annotations

import hashlib
import json
import re


VERSION = "review_source_spans_v1"


def source_spans(sources: list[dict]) -> tuple[list[dict], dict[str, dict]]:
    """Replace each excerpt with ordered exact spans, retaining every character."""
    packet, registry = [], {}
    source_ids = set()
    for row in sources:
        identity, content = row["id"], row["content"]
        if not isinstance(identity, str) or not identity or identity in source_ids:
            raise ValueError("ambiguous_source_id")
        if not isinstance(content, str):
            raise ValueError("invalid_source_content")
        source_ids.add(identity)
        digest = hashlib.sha256(content.encode()).hexdigest()
        spans, start = [], 0
        while start < len(content):
            end = min(start + 320, len(content))
            if end < len(content):
                boundaries = [m.end() for m in re.finditer(r"[\n。；！？]", content[start:end])]
                if boundaries and boundaries[-1] >= 160:
                    end = start + boundaries[-1]
            quote = content[start:end]
            binding = json.dumps([identity, digest, start, end], ensure_ascii=False)
            reference = "q_" + hashlib.sha256(binding.encode()).hexdigest()[:12]
            if reference in registry:
                raise ValueError("ambiguous_quote_id")
            registry[reference] = {
                "source_id": identity, "quote": quote,
                "excerpt_start": start, "excerpt_end": end,
                "excerpt_sha256": digest,
            }
            spans.append({"quote_id": reference, "text": quote})
            start = end
        packet.append({**{k: v for k, v in row.items() if k != "content"},
                       "content_spans": spans, "excerpt_sha256": digest})
    return packet, registry


KIMI_RESPONSE_CHANNEL = "<|close|>think<|sep|><|open|>response<|sep|>"


def expand_review(raw: str, sources: list[dict]) -> tuple[str, dict]:
    """Resolve references only from a complete final object and this packet."""
    if not isinstance(raw, str):
        raise ValueError("expected_text")
    content = raw.strip()
    # The gateway occasionally leaks Kimi's chat template into content. Its own
    # think/response delimiter, not a substring search, marks the final answer.
    if not content.startswith("[committee_task_absent]") and KIMI_RESPONSE_CHANNEL in content:
        content = content.rsplit(KIMI_RESPONSE_CHANNEL, 1)[1].strip()
    fence = re.fullmatch(r"```(?:json)?[ \t]*\r?\n(.*?)\r?\n```", content,
                         flags=re.IGNORECASE | re.DOTALL)
    if fence:
        content = fence.group(1)

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate_field")
            result[key] = value
        return result

    review = json.loads(content, object_pairs_hook=unique)
    if not isinstance(review, dict):
        raise ValueError("expected_object")
    if "citations" in review or "citation_resolution" in review:
        raise ValueError("unexpected_generated_citations")
    refs = review.pop("citation_ids", None)
    if not isinstance(refs, list) or len(refs) > 8 or any(not isinstance(r, str) for r in refs):
        raise ValueError("invalid_citation_ids")
    _, registry = source_spans(sources)
    if any(ref not in registry for ref in refs):
        raise ValueError("unknown_quote_id")
    review["citations"] = [{k: registry[ref][k] for k in ("source_id", "quote")} for ref in refs]
    resolution = {"version": VERSION, "references": [
        {"quote_id": ref, **registry[ref]} for ref in refs]}
    return json.dumps(review, ensure_ascii=False), resolution
