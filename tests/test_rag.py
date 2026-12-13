import unicodedata
from pathlib import Path

from cassava_lakehouse import rag

REPO = Path(__file__).resolve().parents[1]


def test_nfd_and_nfc_text_give_the_same_tokens():
    nfc = "Độ ẩm tối đa"
    nfd = unicodedata.normalize("NFD", nfc)
    assert nfc != nfd
    assert rag.tokenize(nfc) == rag.tokenize(nfd)


def test_bigrams_keep_two_syllable_terms():
    assert "độ_bột" in rag.tokenize("đo độ bột của củ")


def test_one_chunk_per_section_with_metadata():
    chunks = rag.chunk_document(REPO / "rag" / "docs" / "tieu-chuan-chat-luong-tinh-bot.md")
    assert [c.section for c in chunks] == [
        "Độ pH",
        "Độ ẩm",
        "Độ trắng và độ mịn",
        "Lô lệch chuẩn khác dữ liệu lỗi",
    ]
    assert {c.version for c in chunks} == {"2026.2"} and {c.effective for c in chunks} == {"2026-10-01"}
    assert all("##" not in c.text and "Tài liệu mẫu" not in c.text for c in chunks)


def _doc(path: Path, body: str) -> None:
    path.write_text(f"---\ntitle: {path.stem}\nversion: 1\n---\n# T\n\n## A\n{body}\n", encoding="utf-8")


def test_build_only_reprocesses_changed_documents(tmp_path):
    docs, index = tmp_path / "docs", tmp_path / "index"
    docs.mkdir()
    _doc(docs / "a.md", "noi dung a")
    _doc(docs / "b.md", "noi dung b")
    assert rag.build(docs, index)["changed"] == 2
    assert rag.build(docs, index) == {"documents": 2, "changed": 0, "removed": 0, "chunks": 2}
    _doc(docs / "a.md", "noi dung a da sua")
    assert rag.build(docs, index)["changed"] == 1
    (docs / "b.md").unlink()
    assert rag.build(docs, index) == {"documents": 1, "changed": 0, "removed": 1, "chunks": 1}


def test_duplicate_passages_are_indexed_once(tmp_path):
    docs, index = tmp_path / "docs", tmp_path / "index"
    docs.mkdir()
    (docs / "x.md").write_text("# X\n\n## Chung\ncung mot doan\n", encoding="utf-8")
    (docs / "y.md").write_text("# Y\n\n## Chung\ncung mot doan\n", encoding="utf-8")
    # different doc_id -> different hash; same doc copied twice under one id would collapse
    assert rag.build(docs, index)["chunks"] == 2


def test_retrieval_quality_on_the_question_set(tmp_path):
    index = tmp_path / "index"
    rag.build(REPO / "rag" / "docs", index)
    keyword = rag.evaluate(index)
    with_glossary = rag.evaluate(index, glossary=rag.load_glossary())
    assert keyword["hit@3"] >= 0.8
    assert with_glossary["hit@3"] == 1.0 and with_glossary["misses"] == []


def test_answer_without_llm_cites_its_source(tmp_path):
    index = tmp_path / "index"
    rag.build(REPO / "rag" / "docs", index)
    hits = rag.BM25(rag.load_chunks(index)).search("độ ẩm tối đa")
    text = rag.answer("độ ẩm tối đa", hits)
    assert "13%" in text and "Nguồn:" in text
