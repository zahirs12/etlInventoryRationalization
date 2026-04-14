"""
agents/report_agent.py
======================
ReportAgent — generates all output artefacts from enriched patterns.

Output files written to ``output/<run_id>/``
---------------------------------------------
+---------------------------+---------------------------------------------+
| File                      | Description                                 |
+===========================+=============================================+
| ``inventory.json``        | Full enriched pattern list (machine-readable)|
+---------------------------+---------------------------------------------+
| ``inventory.xlsx``        | 5-sheet Excel workbook (board-ready)        |
+---------------------------+---------------------------------------------+
| ``inventory.html``        | Interactive sortable/filterable dashboard   |
+---------------------------+---------------------------------------------+
| ``migration_plan.md``     | LLM-generated phased migration roadmap     |
+---------------------------+---------------------------------------------+
| ``complexity_summary.json``| Complexity tier distribution              |
+---------------------------+---------------------------------------------+

The ``migration_plan.md`` is the **only** LLM call in this agent — all
other outputs are generated deterministically from ``ctx.enriched_patterns``.
"""
from __future__ import annotations

import json
import logging
from collections import Counter
from pathlib import Path

from agents.base import BaseAgent
from core.models import PipelineContext
from prompts.templates import MIGRATION_PLAN_SYSTEM, build_migration_plan_prompt

logger = logging.getLogger(__name__)

#: Tier → (background hex, font hex) for Excel and HTML colour-coding.
TIER_COLORS: dict[str, tuple[str, str]] = {
    "Simple":       ("C6EFCE", "276221"),
    "Medium":       ("FFEB9C", "9C6500"),
    "Complex":      ("FFC7CE", "9C0006"),
    "Very Complex": ("FF4444", "FFFFFF"),
}

#: Priority → (background hex, font hex)
PRIO_COLORS: dict[str, tuple[str, str]] = {
    "Critical": ("FFC7CE", "9C0006"),
    "High":     ("FFEB9C", "9C6500"),
    "Medium":   ("C6EFCE", "276221"),
    "Low":      ("EBF1DE", "375623"),
}


class ReportAgent(BaseAgent):
    """
    Generates all output artefacts from enriched patterns.

    Most outputs are deterministic.  Only ``migration_plan.md`` requires
    an LLM call.
    """

    name = "ReportAgent"

    def _execute(self, ctx: PipelineContext) -> dict:
        """
        Write all output files and return a list of written paths.

        Parameters
        ----------
        ctx:
            Pipeline context. Reads ``ctx.enriched_patterns`` and
            ``ctx.complexity_results``.

        Returns
        -------
        dict
            ``output_dir``, ``files_written``, ``pattern_count``.
        """
        out_dir = Path(ctx.output_dir) / ctx.run_id
        out_dir.mkdir(parents=True, exist_ok=True)
        written: list[str] = []

        # 1. Full inventory JSON (always written)
        written.append(str(self._write_json(ctx.enriched_patterns, out_dir)))

        # 2. Complexity summary JSON (always written)
        written.append(str(self._write_complexity(ctx.complexity_results, out_dir)))

        # 3. Interactive HTML dashboard (always written)
        written.append(str(self._write_html(ctx, out_dir)))

        # 4. Migration plan Markdown (LLM call)
        try:
            written.append(str(self._write_plan(ctx, out_dir)))
        except Exception as exc:
            self.obs.log_error(
                f"Migration plan generation failed: {exc}",
                exc=exc, job_id=ctx.job_id, agent=self.name,
            )

        # 5. Excel workbook (requires openpyxl — optional dependency)
        try:
            written.append(str(self._write_excel(ctx, out_dir)))
        except ImportError:
            self.obs.log_app(
                "openpyxl not installed — Excel output skipped.  "
                "Run: pip install openpyxl",
                level="WARNING", job_id=ctx.job_id, agent=self.name,
            )
        except Exception as exc:
            self.obs.log_error(
                f"Excel write failed: {exc}",
                exc=exc, job_id=ctx.job_id, agent=self.name,
            )

        return {
            "output_dir":    str(out_dir),
            "files_written": written,
            "pattern_count": len(ctx.enriched_patterns),
        }

    # ── JSON ─────────────────────────────────────────────────────────

    def _write_json(self, patterns: list[dict], out_dir: Path) -> Path:
        """Write full enriched pattern list to ``inventory.json``."""
        path = out_dir / "inventory.json"
        path.write_text(
            json.dumps(patterns, indent=2, default=str), encoding="utf-8"
        )
        return path

    # ── Complexity summary ────────────────────────────────────────────

    def _write_complexity(self, results: dict, out_dir: Path) -> Path:
        """Write complexity tier results to ``complexity_summary.json``."""
        path = out_dir / "complexity_summary.json"
        path.write_text(
            json.dumps(results, indent=2, default=str), encoding="utf-8"
        )
        return path

    # ── Migration plan (LLM) ─────────────────────────────────────────

    def _write_plan(self, ctx: PipelineContext, out_dir: Path) -> Path:
        """Generate and write the migration roadmap via LLM."""
        job_names   = list({p.get("_job_name", "") for p in ctx.enriched_patterns})
        name_str    = ", ".join(job_names[:5]) + ("..." if len(job_names) > 5 else "")
        user_prompt = build_migration_plan_prompt(
            json.dumps(ctx.enriched_patterns[:20], indent=2, default=str),
            name_str,
        )
        plan_md = self._llm(MIGRATION_PLAN_SYSTEM, user_prompt, ctx)
        path    = out_dir / "migration_plan.md"
        path.write_text(plan_md, encoding="utf-8")
        return path

    # ── HTML ─────────────────────────────────────────────────────────

    def _write_html(self, ctx: PipelineContext, out_dir: Path) -> Path:
        """Generate an interactive HTML dashboard."""
        patterns = ctx.enriched_patterns
        cr       = ctx.complexity_results

        tier_css = {
            "Simple":       'style="background:#c6efce;color:#276221"',
            "Medium":       'style="background:#ffeb9c;color:#9c6500"',
            "Complex":      'style="background:#ffc7ce;color:#9c0006"',
            "Very Complex": 'style="background:#ff4444;color:#fff;font-weight:700"',
        }
        prio_css = {
            "Critical": 'style="background:#ff4444;color:#fff"',
            "High":     'style="background:#ffa500;color:#fff"',
            "Medium":   'style="background:#ffd700;color:#333"',
            "Low":      'style="background:#90ee90;color:#333"',
        }

        rows = ""
        for p in patterns:
            jt  = p.get("_complexity_tier", "")
            pri = p.get("migration_priority", "")
            kws = " ".join(
                f'<span class="kw">{k}</span>'
                for k in p.get("keywords", [])[:5]
            )
            reg = " ".join(
                f'<span class="reg">{f}</span>'
                for f in p.get("regulatory_flags", [])
            )
            db_feats = ", ".join(p.get("databricks_features", []))
            rows += (
                f"<tr>"
                f'<td class="mono">{p.get("_job_name","")}</td>'
                f'<td><span class="badge" {tier_css.get(jt,"")}>{jt}</span></td>'
                f"<td><b>{p.get('pattern_name','')}</b>"
                f"<br/><small>{p.get('pattern_category','')}</small></td>"
                f"<td>{p.get('confidence_score',0)}%</td>"
                f'<td><span class="badge" {prio_css.get(pri,"")}>{pri}</span></td>'
                f"<td>{p.get('migration_effort_days','?')}d</td>"
                f'<td><small class="db">{db_feats}</small></td>'
                f"<td>{kws} {reg}</td>"
                f"<td><small>{p.get('migration_notes','')[:140]}</small></td>"
                f"</tr>"
            )

        tier_counts  = Counter(v.get("tier","?") for v in cr.values())
        total_effort = sum(
            p.get("migration_effort_days", 0) for p in patterns
            if isinstance(p.get("migration_effort_days"), int)
        )
        dist_html = "".join(
            f'<div class="db-bar"><span class="badge" {tier_css.get(t,"")}>{t}</span>'
            f'<span class="cnt">{tier_counts.get(t,0)}</span></div>'
            for t in ["Simple", "Medium", "Complex", "Very Complex"]
        )

        html = f"""<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"/>
<title>ETL Inventory {ctx.run_id}</title>
<style>
:root{{--bg:#0d1117;--s:#161b22;--b:#30363d;--t:#e6edf3;--m:#8b949e;--a:#58a6ff;}}
*{{box-sizing:border-box;margin:0;padding:0;}}
body{{font-family:'Segoe UI',sans-serif;background:var(--bg);color:var(--t);padding:2rem;font-size:13px;}}
h1{{font-size:1.4rem;color:var(--a);margin-bottom:.2rem;}}
.meta{{color:var(--m);font-size:.78rem;margin-bottom:1rem;}}
.stats{{display:flex;gap:.8rem;flex-wrap:wrap;margin-bottom:1rem;}}
.stat{{background:var(--s);border:1px solid var(--b);border-radius:8px;padding:.7rem 1rem;min-width:100px;}}
.sv{{font-size:1.6rem;font-weight:700;color:var(--a);}}.sl{{font-size:.67rem;color:var(--m);text-transform:uppercase;}}
.dist{{display:flex;gap:.5rem;flex-wrap:wrap;margin-bottom:1rem;}}
.db-bar{{display:flex;align-items:center;gap:.3rem;background:var(--s);border:1px solid var(--b);border-radius:6px;padding:.3rem .6rem;}}
.cnt{{color:var(--m);font-size:.78rem;margin-left:.3rem;}}
input{{width:100%;padding:.5rem .8rem;margin-bottom:.8rem;background:var(--s);border:1px solid var(--b);border-radius:6px;color:var(--t);font-size:.82rem;}}
table{{width:100%;border-collapse:collapse;}}
th{{background:var(--s);color:var(--m);font-weight:600;padding:.5rem .7rem;text-align:left;border-bottom:2px solid var(--b);cursor:pointer;font-size:.75rem;white-space:nowrap;}}
th:hover{{color:var(--a);}}
td{{padding:.45rem .7rem;border-bottom:1px solid var(--b);vertical-align:top;}}
tr:hover td{{background:rgba(88,166,255,.05);}}
.badge{{display:inline-block;padding:.15rem .45rem;border-radius:4px;font-size:.7rem;font-weight:600;}}
.kw{{display:inline-block;background:#1c2d40;color:#58a6ff;border-radius:3px;padding:.1rem .3rem;font-size:.63rem;margin:1px;}}
.reg{{display:inline-block;background:#3d1c1c;color:#f85149;border-radius:3px;padding:.1rem .3rem;font-size:.63rem;margin:1px;}}
.db{{color:#3fb950;}}.mono{{font-family:monospace;font-size:.7rem;color:var(--m);}}
</style></head><body>
<h1>ETL Inventory — Run {ctx.run_id}</h1>
<p class="meta">Type: {ctx.file_type.value} | Jobs: {len(ctx.parsed_jobs)} | Patterns: {len(patterns)} | Est. {total_effort}d</p>
<div class="stats">
  <div class="stat"><div class="sv">{len(ctx.parsed_jobs)}</div><div class="sl">Jobs</div></div>
  <div class="stat"><div class="sv">{len(patterns)}</div><div class="sl">Patterns</div></div>
  <div class="stat"><div class="sv">{total_effort}</div><div class="sl">Est. Days</div></div>
</div>
<div class="dist">{dist_html}</div>
<input type="text" id="q" placeholder="Search jobs, patterns, tiers, keywords..."/>
<table id="t">
<thead><tr>
  <th onclick="s(0)">Job</th><th onclick="s(1)">Complexity</th>
  <th onclick="s(2)">Pattern</th><th onclick="s(3)">Conf</th>
  <th onclick="s(4)">Priority</th><th onclick="s(5)">Effort</th>
  <th>Databricks Features</th><th>Tags/Flags</th><th>Notes</th>
</tr></thead>
<tbody>{rows}</tbody></table>
<script>
document.getElementById('q').addEventListener('input',function(){{
  const q=this.value.toLowerCase();
  document.querySelectorAll('#t tbody tr').forEach(r=>{{
    r.style.display=r.textContent.toLowerCase().includes(q)?'':'none';
  }});
}});
function s(c){{
  const tb=document.querySelector('#t tbody');
  [...tb.rows].sort((a,b)=>a.cells[c].textContent.localeCompare(b.cells[c].textContent))
    .forEach(r=>tb.appendChild(r));
}}
</script></body></html>"""

        path = out_dir / "inventory.html"
        path.write_text(html, encoding="utf-8")
        return path

    # ── Excel ─────────────────────────────────────────────────────────

    def _write_excel(self, ctx: PipelineContext, out_dir: Path) -> Path:
        """
        Write a 5-sheet Excel workbook to ``inventory.xlsx``.

        Requires ``openpyxl``.  Sheets:
        1. Pattern Inventory (colour-coded by tier + priority)
        2. Complexity Summary
        3. Complexity Distribution
        4. PySpark Skeletons
        5. Migration Pipeline (sorted by priority × complexity)
        """
        import openpyxl
        from openpyxl.styles import Alignment, Font, PatternFill
        from openpyxl.utils import get_column_letter

        wb   = openpyxl.Workbook()
        hf   = PatternFill("solid", fgColor="1F3864")
        hft  = Font(color="FFFFFF", bold=True, size=10)
        wrap = Alignment(wrap_text=True, vertical="top")

        def hdr(ws, r, c, v):
            """Apply header cell formatting."""
            cell = ws.cell(r, c, v)
            cell.fill = hf; cell.font = hft
            cell.alignment = Alignment(wrap_text=True, vertical="center", horizontal="center")

        def tier_fill(tier: str):
            bg, fg = TIER_COLORS.get(tier, ("FFFFFF", "000000"))
            return PatternFill("solid", fgColor=bg), Font(color=fg, bold=True, size=9)

        def prio_fill(prio: str):
            bg, fg = PRIO_COLORS.get(prio, ("FFFFFF", "000000"))
            return PatternFill("solid", fgColor=bg), Font(color=fg, bold=True, size=9)

        patterns = ctx.enriched_patterns
        cr       = ctx.complexity_results

        # ── Sheet 1: Pattern Inventory ────────────────────────────────
        ws1 = wb.active; ws1.title = "Pattern Inventory"
        cols1 = ["Job", "Complexity", "Pattern", "Category",
                 "Conf", "Priority", "Effort(d)",
                 "Databricks Features", "Reg Flags", "Migration Notes"]
        for c, v in enumerate(cols1, 1): hdr(ws1, 1, c, v)
        for ri, p in enumerate(patterns, 2):
            jt = p.get("_complexity_tier", "")
            pr = p.get("migration_priority", "")
            tf, tfo = tier_fill(jt); pf, pfo = prio_fill(pr)
            vals = [p.get("_job_name",""), jt, p.get("pattern_name",""),
                    p.get("pattern_category",""), p.get("confidence_score",0),
                    pr, p.get("migration_effort_days",0),
                    ", ".join(p.get("databricks_features",[])),
                    ", ".join(p.get("regulatory_flags",[])),
                    p.get("migration_notes","")[:300]]
            for c, v in enumerate(vals, 1):
                cell = ws1.cell(ri, c, v); cell.alignment = wrap
                if c == 2: cell.fill = tf; cell.font = tfo
                if c == 6: cell.fill = pf; cell.font = pfo
        ws1.freeze_panes = "A2"

        # ── Sheet 2: Complexity by Job ────────────────────────────────
        ws2 = wb.create_sheet("Complexity by Job")
        cols2 = ["Job Name", "Tier", "Tier #", "Score", "Confidence", "Rationale"]
        for c, v in enumerate(cols2, 1): hdr(ws2, 1, c, v)
        for ri, (jname, crd) in enumerate(cr.items(), 2):
            tier = crd.get("tier", "")
            tf, tfo = tier_fill(tier)
            vals = [jname, tier, crd.get("tier_numeric",0),
                    crd.get("score",0), crd.get("confidence",0),
                    crd.get("rationale","")[:200]]
            for c, v in enumerate(vals, 1):
                cell = ws2.cell(ri, c, v); cell.alignment = wrap
                if c == 2: cell.fill = tf; cell.font = tfo
        ws2.freeze_panes = "A2"

        # ── Sheet 3: Tier Distribution ────────────────────────────────
        ws3 = wb.create_sheet("Tier Distribution")
        ws3["A1"] = "Complexity Distribution"; ws3["A1"].font = Font(bold=True, size=13)
        from collections import Counter
        tier_ct = Counter(v.get("tier","?") for v in cr.values())
        pat_ct  = Counter(p.get("_complexity_tier","?") for p in patterns)
        for c, v in enumerate(["Tier","Jobs","Patterns","Effort(d)"], 1):
            ws3.cell(3, c, v).font = Font(bold=True)
        for ri, tier in enumerate(["Simple","Medium","Complex","Very Complex"], 4):
            t_eff = sum(
                p.get("migration_effort_days", 0) for p in patterns
                if p.get("_complexity_tier") == tier
                and isinstance(p.get("migration_effort_days"), int)
            )
            tf, tfo = tier_fill(tier)
            vals = [tier, tier_ct.get(tier,0), pat_ct.get(tier,0), t_eff]
            for c, v in enumerate(vals, 1):
                cell = ws3.cell(ri, c, v)
                if c == 1: cell.fill = tf; cell.font = tfo

        # ── Sheet 4: PySpark Skeletons ────────────────────────────────
        ws4 = wb.create_sheet("PySpark Skeletons")
        for c, v in enumerate(["Job","Pattern","PySpark Skeleton"], 1): hdr(ws4, 1, c, v)
        for ri, p in enumerate(patterns, 2):
            ws4.cell(ri, 1, p.get("_job_name",""))
            ws4.cell(ri, 2, p.get("pattern_name",""))
            ws4.cell(ri, 3, p.get("pyspark_skeleton","N/A")).alignment = wrap
        ws4.column_dimensions["C"].width = 90

        # ── Sheet 5: Migration Pipeline ───────────────────────────────
        ws5 = wb.create_sheet("Migration Pipeline")
        cols5 = ["Priority","Job","Complexity","Pattern","Category",
                 "Effort(d)","Reuse","Databricks Features","Testing"]
        for c, v in enumerate(cols5, 1): hdr(ws5, 1, c, v)
        sorted_p = sorted(
            patterns,
            key=lambda p: (
                {"Critical":0,"High":1,"Medium":2,"Low":3}.get(
                    p.get("migration_priority",""), 4),
                -(p.get("_complexity_numeric", 0)),
            ),
        )
        for ri, p in enumerate(sorted_p, 2):
            pr = p.get("migration_priority",""); jt = p.get("_complexity_tier","")
            pf, pfo = prio_fill(pr); tf, tfo = tier_fill(jt)
            vals = [pr, p.get("_job_name",""), jt, p.get("pattern_name",""),
                    p.get("pattern_category",""), p.get("migration_effort_days",0),
                    p.get("reuse_potential",""),
                    ", ".join(p.get("databricks_features",[])),
                    p.get("testing_approach","")]
            for c, v in enumerate(vals, 1):
                cell = ws5.cell(ri, c, v); cell.alignment = wrap
                if c == 1: cell.fill = pf; cell.font = pfo
                if c == 3: cell.fill = tf; cell.font = tfo
        ws5.freeze_panes = "A2"

        path = out_dir / "inventory.xlsx"
        wb.save(str(path))
        return path

    def _input_summary(self, ctx: PipelineContext) -> dict:
        return {"patterns": len(ctx.enriched_patterns)}
