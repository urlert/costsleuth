"""Tests for the report renderer, run against the example findings JSON.

Run: python3 -m unittest discover -s tests/report -v
"""
import copy
import importlib.util
import json
import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("render_report", ROOT / "skills/costsleuth/report/render_report.py")
rr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rr)
EXAMPLE = json.loads((ROOT / "examples/snowflake-sample-findings.json").read_text())


class Validate(unittest.TestCase):
    def test_example_is_valid(self):
        self.assertEqual(rr.validate(EXAMPLE), [])

    def test_catches_problems(self):
        doc = copy.deepcopy(EXAMPLE)
        del doc["meta"]["currency"]
        doc["findings"][0]["savings"]["low"] = 10**9
        doc["findings"][1]["savings"]["confidence"] = "Very high"
        del doc["findings"][2]["fix"]
        errs = " | ".join(rr.validate(doc))
        for expected in ("meta.currency", "low is greater than high", "confidence must be", "missing fix"):
            self.assertIn(expected, errs)


class Markdown(unittest.TestCase):
    def test_sections_and_order(self):
        md = rr.render_markdown(EXAMPLE)
        for heading in ("## 1. Executive summary", "## 2. Spend breakdown", "## 3. Findings",
                        "## 4. Things that looked fine", "## 5. Caveats and data gaps", "## Appendix: method"):
            self.assertIn(heading, md)
        ids = re.findall(r"^### (F\d+)\.", md, re.M)
        lows = {f["id"]: f["savings"]["low"] for f in EXAMPLE["findings"]}
        self.assertEqual([lows[i] for i in ids], sorted(lows.values(), reverse=True))
        self.assertIn("-- Rollback:", md)
        self.assertIn("Run log", md)

    def test_summary_only_has_no_details(self):
        md = rr.render_markdown(EXAMPLE, summary_only=True)
        self.assertNotIn("### F1.", md)
        self.assertNotIn("## Appendix", md)

    def test_windows_are_labeled(self):
        doc = copy.deepcopy(EXAMPLE)
        doc["findings"][0]["window"] = "query history: last 3 days, scaled ×10"
        doc["spend"]["by_tenant"] = [{"name": "TENANT_A", "compute": 100, "storage": 20, "share": 0.5}]
        doc["spend"]["by_tenant_compute_window"] = "last 3 days, ×10"
        doc["spend"]["by_tenant_storage_window"] = "30-day average"
        md, page = rr.render_markdown(doc), rr.render_html(doc)
        for out in (md, page):
            self.assertIn("query history: last 3 days, scaled ×10", out)
            self.assertIn("Compute (last 3 days, ×10)", out)
            self.assertIn("Storage (30-day average)", out)

    def test_assumed_rate_banner(self):
        doc = copy.deepcopy(EXAMPLE)
        doc["meta"]["unit_price_source"] = "assumed"
        self.assertIn("Assumed rate", rr.render_markdown(doc))
        self.assertIn("Assumed rate", rr.render_html(doc))


class Html(unittest.TestCase):
    def setUp(self):
        self.html = rr.render_html(EXAMPLE)

    def test_self_contained_and_locked_down(self):
        self.assertIn("Content-Security-Policy", self.html)
        self.assertIn("default-src 'none'", self.html)
        self.assertIsNone(re.search(r"(src|href)\s*=", self.html, re.I))
        self.assertIsNone(re.search(r"https?://", self.html))
        self.assertNotIn("<link", self.html)

    def test_interactive_parts_present(self):
        for needle in ('class="sortable"', 'class="copy"', "<details>", "<svg", 'id="toggle-summary"', "confidence</span>"):
            self.assertIn(needle, self.html)
        self.assertEqual(self.html.count('class="finding detail"'), len(EXAMPLE["findings"]))

    def test_escapes_content(self):
        doc = copy.deepcopy(EXAMPLE)
        doc["findings"][0]["title"] = "<script>alert(1)</script>"
        out = rr.render_html(doc)
        self.assertNotIn("<script>alert(1)", out)
        self.assertIn("&lt;script&gt;", out)


class Anonymize(unittest.TestCase):
    def test_no_identifier_survives(self):
        doc, mapping = rr.anonymize(EXAMPLE, "salt")
        names = [EXAMPLE["meta"]["account"]] + [n for v in EXAMPLE["identifiers"].values() for n in v]
        for out in (rr.render_markdown(doc), rr.render_html(doc)):
            for name in names:
                plain = re.fullmatch(r"[A-Za-z]+", name) is not None  # plain words: only non-lowercase forms
                found = [m.group(0) for m in re.finditer(r"(?<![A-Za-z0-9_])" + re.escape(name) + r"(?![A-Za-z0-9_])", out, re.I)
                         if not (plain and m.group(0).islower())]
                self.assertEqual(found, [], name)
        self.assertTrue(doc["meta"]["anonymized"])
        self.assertNotIn("identifiers", doc)
        self.assertTrue(all(re.fullmatch(r"[A-Z]+_[0-9a-f]{5}", t) for t in mapping.values()))

    def test_plain_word_names_leave_prose_alone(self):
        doc, mapping = rr.anonymize(EXAMPLE, "salt")
        f7 = next(f for f in doc["findings"] if f["id"] == "F7")
        self.assertIn("rebuilt from raw data", f7["risk_note"])          # prose kept
        self.assertNotIn("RAW.EVENTS", json.dumps(doc))                   # identifier replaced
        self.assertIn(mapping["RAW.EVENTS.EVENTS_RAW"], json.dumps(doc))

    def test_tokens_are_stable_for_a_salt(self):
        self.assertEqual(rr.anonymize(EXAMPLE, "s1")[1], rr.anonymize(EXAMPLE, "s1")[1])
        self.assertNotEqual(rr.anonymize(EXAMPLE, "s1")[1], rr.anonymize(EXAMPLE, "s2")[1])


class Compare(unittest.TestCase):
    def test_resolved_new_open(self):
        prev = copy.deepcopy(EXAMPLE)
        now = copy.deepcopy(EXAMPLE)
        now["findings"] = [f for f in now["findings"] if f["id"] != "F1"]  # F1 fixed
        now["findings"].append(dict(copy.deepcopy(EXAMPLE["findings"][0]), id="F9", pattern="SF16", resources=["ETL_WH"],
                                    title="New failing job"))
        cmp = rr.compare_runs(now, prev)
        self.assertEqual([f["id"] for f in cmp["resolved"]], ["F1"])
        self.assertEqual([f["id"] for f in cmp["new"]], ["F9"])
        self.assertEqual(len(cmp["open"]), len(EXAMPLE["findings"]) - 1)
        self.assertIn("Since the last run", rr.render_markdown(now, cmp))


class SparkShape(unittest.TestCase):
    """Spark reports: a custom title, time saved per run, and fixes in languages other than SQL."""

    def doc(self):
        doc = copy.deepcopy(EXAMPLE)
        doc["meta"].update(platform="Spark", title="Spark job investigation: nightly_orders", unit="core-hour",
                           unit_price=0.06, period={"start": "2026-11-29", "end": "2026-11-29"})
        doc["summary"]["time_saved"] = {"low": 18, "high": 30, "unit": "min per run"}
        f = doc["findings"][0]
        f["time_saved"] = {"low": 12, "high": 20, "unit": "min per run"}
        f["fix"] = {"summary": "Broadcast the small side", "code": 'big.join(F.broadcast(small), "k")',
                    "lang": "python", "rollback": "remove the broadcast hint"}
        return doc

    def test_markdown(self):
        md = rr.render_markdown(self.doc())
        self.assertIn("# Spark job investigation: nightly_orders", md)
        self.assertIn("**Estimated time saved:** 18–30 min per run", md)
        self.assertIn("- **Estimated time saved:** 12–20 min per run", md)
        self.assertIn("```python", md)
        self.assertIn("# Rollback:\n  # remove the broadcast hint", md)
        self.assertNotIn("of monthly spend", md)          # no period days: no share

    def test_html_and_summary(self):
        doc = self.doc()
        out = rr.render_html(doc)
        self.assertIn("<title>Spark job investigation: nightly_orders</title>", out)
        self.assertIn("Fix (python)", out)
        self.assertIn("Estimated time saved", out)
        self.assertIn("Time saved", rr.render_markdown(doc, summary_only=True))
        self.assertEqual(rr.validate(doc), [])

    def test_bad_time_saved_is_rejected(self):
        doc = self.doc()
        doc["findings"][0]["time_saved"] = {"low": 30, "high": 10}
        self.assertTrue(any("time_saved" in e for e in rr.validate(doc)))


class Formatting(unittest.TestCase):
    def test_money_and_change(self):
        self.assertEqual(rr.money(1700, "USD"), "$1,700")
        self.assertEqual(rr.money(94, "USD"), "$94")
        self.assertEqual(rr.money(2.6, "USD"), "$2.60")
        self.assertEqual(rr.money(1500, "CHF"), "1,500 CHF")
        self.assertEqual(rr.money_range(1300, 2000, "EUR"), "€1,300–€2,000")
        self.assertEqual(rr.change(100, 100), "flat")
        self.assertEqual(rr.change(117, 100), "+17%")
        self.assertEqual(rr.nice_max(736), 1000)
        self.assertEqual(rr.nice_max(240), 250)


if __name__ == "__main__":
    unittest.main()
