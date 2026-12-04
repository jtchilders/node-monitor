"""Documentation contract: the operator-facing storage reference states the critical claims."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STORAGE = ROOT / "docs" / "data-storage.md"
README = ROOT / "README.md"
M3_SMOKE = ROOT / "docs" / "m3-smoke.md"


def _text(path: Path) -> str:
   assert path.is_file(), f"missing documentation file: {path.relative_to(ROOT)}"
   return " ".join(path.read_text(encoding="utf-8").split())


def _section(text: str, heading: str) -> str:
   match = re.search(rf"## {re.escape(heading)}\b(.*?)(?=## |\Z)", text, re.DOTALL)
   assert match, f"missing section: {heading}"
   return match.group(1)


def test_postgresql_is_the_active_operational_store():
   text = _text(STORAGE)
   assert "PostgreSQL is the active operational store" in text
   for table in (
      "live_processes",
      "process_samples",
      "command_lines",
      "node_metrics_1m",
      "user_usage_5m",
      "node_usage_5m",
   ):
      assert f"`{table}`" in text, table


def test_process_samples_is_selective_with_30_day_retention():
   section = _section(_text(STORAGE), "process_samples")
   assert "30 days" in section
   assert "(system, node, ts, pid, start_time)" in section
   assert "minute zero of each hour" in section
   assert "not every process in every minute" in section
   assert "cannot prove" in _text(STORAGE)


def test_command_lines_is_a_730_day_catalog():
   section = _section(_text(STORAGE), "command_lines")
   assert "(system, username, cmdline_hash)" in section
   assert "730 days" in section
   assert "last_seen" in section
   assert "including system processes" in section


def test_full_command_arguments_are_documented_as_sensitive():
   text = _text(STORAGE)
   assert "complete command arguments except where" in text
   assert "best-effort masking" in text
   assert "sensitive operational telemetry" in text
   assert "authorized ALCF accounts" in text
   assert "does not detect secrets" in text
   for path in (STORAGE, README, M3_SMOKE):
      assert not re.search(r"\bredacted (cmdline|command)", _text(path), re.IGNORECASE), path.name


def test_diagnostic_jsonl_is_not_presented_as_the_operational_store():
   text = _text(STORAGE)
   assert "not the operational store" in text
   assert not re.search(r"JSONL[^.]{0,80}(is|as) the (active )?operational", text, re.IGNORECASE)
   assert not re.search(r"every (user )?process (in )?every minute is (stored|retained)", text)


def test_readme_and_m3_smoke_link_to_the_storage_reference():
   assert "docs/data-storage.md" in _text(README)
   assert "data-storage.md" in _text(M3_SMOKE)


def test_m3_smoke_does_not_overstate_minute_coverage():
   text = _text(M3_SMOKE)
   assert "every user process at minute zero" in text.lower() or "minute 0" in text
   assert "data-storage.md" in text
