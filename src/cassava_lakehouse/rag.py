"""Data for AI: turn internal documents into clean, versioned, searchable chunks (local and free).

The pipeline is the data-engineering half of RAG (retrieval-augmented generation):

    load -> normalize -> chunk by section -> attach metadata -> dedupe -> index -> retrieve -> evaluate

Retrieval uses BM25 written in plain Python, so nothing has to be downloaded and every score can be
explained. Generation is optional: with a local Ollama server (free) the top chunks are sent to a
model; without one, the answer is the best matching passage with its source.

    python -m cassava_lakehouse.rag build
    python -m cassava_lakehouse.rag ask "Độ ẩm tối đa của tinh bột là bao nhiêu?"
    python -m cassava_lakehouse.rag eval
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import unicodedata
import urllib.request
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / "rag"
STOPWORDS = set(
    "là và của có được cho các những một trong khi thì với để này đó theo từ đến không bao nhiêu gì nào "
    "thế như ở ai bị sẽ đã vào ra lại hay hoặc nếu mỗi phải".split()
)


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    doc_id: str
    title: str
    section: str
    text: str
    version: str
    effective: str
    content_hash: str


# ---------- normalize and tokenize ------------------------------------------------------------------


def normalize(text: str) -> str:
    """NFC so 'độ' typed on a Mac (NFD) and on Windows (NFC) become the same token."""
    text = unicodedata.normalize("NFC", text)
    text = re.sub(r"[ \t]+", " ", text)
    return re.sub(r"\n{3,}", "\n\n", text).strip()


def tokenize(text: str) -> list[str]:
    words = [w for w in re.findall(r"\w+", normalize(text).lower()) if w not in STOPWORDS]
    # Vietnamese meaning often lives in two-syllable words ("độ bột", "cân bì"): add bigrams.
    return words + [f"{a}_{b}" for a, b in zip(words, words[1:], strict=False)]


# ---------- load and chunk --------------------------------------------------------------------------


def _front_matter(raw: str) -> tuple[dict[str, str], str]:
    m = re.match(r"^---\n(.*?)\n---\n", raw, re.S)
    if not m:
        return {}, raw
    meta = dict(line.split(":", 1) for line in m.group(1).splitlines() if ":" in line)
    return {k.strip(): v.strip() for k, v in meta.items()}, raw[m.end() :]


def chunk_document(path: Path, max_words: int = 120) -> list[Chunk]:
    """One chunk per '##' section, so an answer never mixes two rules. Long sections are split
    into windows of max_words with a small overlap."""
    meta, body = _front_matter(normalize(path.read_text(encoding="utf-8")))
    doc_id = path.stem
    title = meta.get("title", doc_id)
    chunks: list[Chunk] = []
    for block in re.split(r"\n(?=## )", body):
        lines = [ln for ln in block.splitlines() if ln.strip() and not ln.startswith(("# ", ">"))]
        if not lines or not lines[0].startswith("## "):
            continue
        section = lines[0][3:].strip()
        words = " ".join(lines[1:]).split()
        step = max_words - 20
        for i in range(0, max(len(words), 1), step):
            text = " ".join(words[i : i + max_words])
            h = hashlib.sha256(f"{doc_id}|{section}|{text}".encode()).hexdigest()[:16]
            chunks.append(
                Chunk(
                    f"{doc_id}#{len(chunks)}",
                    doc_id,
                    title,
                    section,
                    text,
                    meta.get("version", ""),
                    meta.get("effective", ""),
                    h,
                )
            )
    return chunks


def build(docs_dir: Path = ROOT / "docs", index_dir: Path = ROOT / "index") -> dict[str, int]:
    """Rebuild only documents whose content changed (same idea as the lakehouse watermark)."""
    index_dir.mkdir(parents=True, exist_ok=True)
    manifest_path, chunks_path = index_dir / "manifest.json", index_dir / "chunks.jsonl"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    old = (
        [Chunk(**json.loads(x)) for x in chunks_path.read_text(encoding="utf-8").splitlines()]
        if chunks_path.exists()
        else []
    )

    current = {p.stem: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(docs_dir.glob("*.md"))}
    changed = {d for d, h in current.items() if manifest.get(d) != h}
    removed = set(manifest) - set(current)

    kept = [c for c in old if c.doc_id in current and c.doc_id not in changed]
    fresh = [c for d in sorted(changed) for c in chunk_document(docs_dir / f"{d}.md")]
    seen, chunks = set(), []
    for c in kept + fresh:  # drop exact duplicate passages copied between documents
        if c.content_hash not in seen:
            seen.add(c.content_hash)
            chunks.append(c)

    chunks_path.write_text(
        "\n".join(json.dumps(asdict(c), ensure_ascii=False) for c in chunks) + "\n", encoding="utf-8"
    )
    manifest_path.write_text(json.dumps(current, indent=2))
    return {
        "documents": len(current),
        "changed": len(changed),
        "removed": len(removed),
        "chunks": len(chunks),
    }


def load_chunks(index_dir: Path = ROOT / "index") -> list[Chunk]:
    path = index_dir / "chunks.jsonl"
    return [Chunk(**json.loads(x)) for x in path.read_text(encoding="utf-8").splitlines() if x.strip()]


# ---------- retrieve --------------------------------------------------------------------------------


def load_glossary(path: Path = ROOT / "glossary.json") -> dict[str, str]:
    if not path.exists():
        return {}
    return {k: v for k, v in json.loads(path.read_text(encoding="utf-8")).items() if not k.startswith("_")}


def expand(query: str, glossary: dict[str, str]) -> str:
    """Keyword search cannot know that 'ướt' means 'độ ẩm'. A business glossary, curated like any
    other reference table, adds the document's term to the user's words."""
    q = normalize(query).lower()
    extra = [term for phrase, term in glossary.items() if normalize(phrase).lower() in q]
    return " ".join([query, *extra])


class BM25:
    """Okapi BM25: a word scores higher when it is rare across chunks and frequent in this one."""

    def __init__(self, chunks: list[Chunk], k1: float = 1.5, b: float = 0.75):
        self.chunks, self.k1, self.b = chunks, k1, b
        self.docs = [tokenize(f"{c.title} {c.section} {c.text}") for c in chunks]
        self.avg = sum(map(len, self.docs)) / max(len(self.docs), 1)
        df = Counter(t for d in self.docs for t in set(d))
        n = len(self.docs)
        self.idf = {t: math.log(1 + (n - f + 0.5) / (f + 0.5)) for t, f in df.items()}

    def search(self, query: str, k: int = 3) -> list[tuple[Chunk, float]]:
        q = tokenize(query)
        scored = []
        for chunk, doc in zip(self.chunks, self.docs, strict=True):
            tf = Counter(doc)
            s = sum(
                self.idf.get(t, 0)
                * tf[t]
                * (self.k1 + 1)
                / (tf[t] + self.k1 * (1 - self.b + self.b * len(doc) / self.avg))
                for t in q
                if t in tf
            )
            if s > 0:
                scored.append((chunk, round(s, 3)))
        return sorted(scored, key=lambda x: -x[1])[:k]


def answer(question: str, hits: list[tuple[Chunk, float]], ollama_model: str | None = None) -> str:
    if not hits:
        return "Không tìm thấy đoạn tài liệu nào liên quan."
    context = "\n\n".join(f"[{c.title} – {c.section}]\n{c.text}" for c, _ in hits)
    if ollama_model:
        prompt = (
            "Trả lời bằng tiếng Việt, chỉ dựa vào tài liệu dưới đây; nếu tài liệu không có thông tin, "
            f"nói không biết.\n\nTài liệu:\n{context}\n\nCâu hỏi: {question}\nTrả lời:"
        )
        req = urllib.request.Request(
            "http://localhost:11434/api/generate",
            data=json.dumps({"model": ollama_model, "prompt": prompt, "stream": False}).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=120) as r:
            return json.loads(r.read())["response"].strip()
    best = hits[0][0]
    return f'{best.text}\n(Nguồn: {best.title} – mục "{best.section}", phiên bản {best.version})'


# ---------- evaluate --------------------------------------------------------------------------------


def evaluate(
    index_dir: Path = ROOT / "index",
    questions: Path = ROOT / "eval" / "questions.jsonl",
    k: int = 3,
    glossary: dict[str, str] | None = None,
) -> dict:
    """Did the right section come back? hit@1, hit@k and MRR over a hand-written question set."""
    engine = BM25(load_chunks(index_dir))
    glossary = glossary or {}
    rows = [json.loads(x) for x in questions.read_text(encoding="utf-8").splitlines() if x.strip()]
    hit1 = hitk = rr = 0.0
    misses = []
    for r in rows:
        ranked = [f"{c.doc_id}/{c.section}" for c, _ in engine.search(expand(r["question"], glossary), k)]
        target = f"{r['doc_id']}/{r['section']}"
        if ranked[:1] == [target]:
            hit1 += 1
        if target in ranked:
            hitk += 1
            rr += 1 / (ranked.index(target) + 1)
        else:
            misses.append(r["question"])
    n = len(rows)
    return {
        "questions": n,
        "hit@1": round(hit1 / n, 3),
        f"hit@{k}": round(hitk / n, 3),
        "mrr": round(rr / n, 3),
        "misses": misses,
    }


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Local RAG data pipeline")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("build")
    ask = sub.add_parser("ask")
    ask.add_argument("question")
    ask.add_argument("--ollama", metavar="MODEL", help="e.g. qwen2.5:3b; needs `ollama serve` running")
    sub.add_parser("eval")
    a = p.parse_args(argv)
    if a.cmd == "build":
        print(json.dumps(build()))
    elif a.cmd == "ask":
        hits = BM25(load_chunks()).search(expand(a.question, load_glossary()))
        for c, s in hits:
            print(f"  {s:6.2f}  {c.title} – {c.section}")
        print("\n" + answer(a.question, hits, a.ollama))
    else:
        report = {"keyword_only": evaluate(), "with_glossary": evaluate(glossary=load_glossary())}
        print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
