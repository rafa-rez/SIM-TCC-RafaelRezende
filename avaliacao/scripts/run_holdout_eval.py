#!/usr/bin/env python3
"""
Runner reprodutível do Holdout de Generalização do Lote II (N=30).

Isola exatamente a variável do Lote II (Prompt A vs. Prompt B) mantendo fixo o
modelo de referência (gpt-4.1-mini, temperature=0.0, rodada única) sobre 30
consultas inéditas congeladas antes da inferência (golden_holdout_v1.0.csv):
  - h1_holdout_prompt_a : gpt-4.1-mini + Prompt A (poscagada_16k)
  - h2_holdout_prompt_b : gpt-4.1-mini + Prompt B (v2_insights)

Avalia Equivalência Funcional sob tau=0.0 (métrica principal) e reporta
sensibilidade com tau=0.005, intervalos de confiança de Wilson (95%), teste
pareado exato de McNemar, latências e custos.

Uso:
  python avaliacao/scripts/run_holdout_eval.py
  python avaliacao/scripts/run_holdout_eval.py --dry-run
  python avaliacao/scripts/run_holdout_eval.py --resume
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import statistics
import sys
import time
from collections import defaultdict
from datetime import datetime
from math import comb
from pathlib import Path

from dotenv import load_dotenv

AVALIACAO_ROOT = Path(__file__).resolve().parents[1]
if str(AVALIACAO_ROOT) not in sys.path:
    sys.path.insert(0, str(AVALIACAO_ROOT))

from eval.lib.budget import BudgetTracker
from eval.lib.checkpoint import append_checkpoint, load_completed_ids, read_all_checkpoints
from eval.lib.compare import compute_metrics
from eval.lib.config_loader import budget_limit_usd, load_config
from eval.lib.duckdb_engine import execute_query_local
from eval.lib.paths import EXPERIMENTOS_ROOT, REPO_ROOT
from eval.lib.prompt_loader import estimate_tokens, load_prompt

DEFAULT_DATASET = AVALIACAO_ROOT / "dados" / "golden_holdout" / "golden_holdout_v1.0.csv"
DEFAULT_REF_DIR = AVALIACAO_ROOT / "dados" / "golden_holdout" / "reference_results"

EXPERIMENTS = [
    ("h1_holdout_prompt_a", "gpt-4.1-mini", "poscagada_16k"),
    ("h2_holdout_prompt_b", "gpt-4.1-mini", "v2_insights"),
]


def wilson_ci(successes: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n <= 0:
        return (0.0, 0.0)
    p = successes / n
    denom = 1.0 + z**2 / n
    center = (p + z**2 / (2.0 * n)) / denom
    margin = (z / denom) * ((p * (1.0 - p) / n + z**2 / (4.0 * n**2)) ** 0.5)
    return (round(max(0.0, center - margin) * 100.0, 2), round(min(1.0, center + margin) * 100.0, 2))


def mcnemar_exact(b: int, c: int) -> float:
    n = b + c
    if n == 0:
        return 1.0
    k = min(b, c)
    return round(min(1.0, 2.0 * sum(comb(n, i) for i in range(k + 1)) / (2**n)), 4)


def clean_json_output(text: str) -> str:
    text = text.strip()
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
    return text.strip()


def resolve_openai_key() -> str:
    if os.getenv("OPENAI_API_KEY", "").strip():
        return os.getenv("OPENAI_API_KEY", "").strip()
    for candidate in (REPO_ROOT / ".env", Path("D:/tiokk-n8n/.env")):
        if candidate.exists():
            load_dotenv(candidate, override=False)
            key = os.getenv("OPENAI_API_KEY", "").strip()
            if key:
                return key
    raise RuntimeError("OPENAI_API_KEY não encontrada no ambiente nem em .env.")


def load_golden(path: Path) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f, delimiter=";"))


def call_llm(
    client,
    *,
    system_prompt: str,
    model: str,
    question: str,
    temperature: float,
    timeout: int,
    max_retries: int,
) -> dict:
    last_err = None
    for attempt in range(1, max_retries + 1):
        try:
            t0 = time.perf_counter()
            resp = client.chat.completions.create(
                model=model,
                temperature=temperature,
                response_format={"type": "json_object"},
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": question},
                ],
                timeout=timeout,
            )
            gen_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            raw = resp.choices[0].message.content or ""
            usage = resp.usage
            parsed = json.loads(clean_json_output(raw))
            return {
                "ok": True,
                "query_sql": parsed.get("query_sql", ""),
                "explicacao": parsed.get("explicacao_tecnica", ""),
                "tokens_in": usage.prompt_tokens if usage else 0,
                "tokens_out": usage.completion_tokens if usage else 0,
                "gen_ms": gen_ms,
                "attempt": attempt,
            }
        except Exception as exc:
            last_err = str(exc)
            time.sleep(2)
    return {
        "ok": False,
        "error": last_err,
        "query_sql": "",
        "tokens_in": 0,
        "tokens_out": 0,
        "gen_ms": 0.0,
    }


def summarize_experiment(name: str, model: str, prompt_variant: str, records: list[dict]) -> dict:
    n = len(records)
    vsr_cnt = sum(1 for r in records if r["metrics_tau0"]["vsr"])
    ef0_cnt = sum(1 for r in records if r["metrics_tau0"]["ex_resposta"])
    ef5_cnt = sum(1 for r in records if r["metrics_tau005"]["ex_resposta"])
    ex_strict_cnt = sum(1 for r in records if r["metrics_tau0"]["ex_strict"])
    gen_ms = [r["timing"]["gen_ms"] for r in records if r.get("timing", {}).get("gen_ms") is not None]
    sql_ms = [r["timing"]["sql_gen_ms"] for r in records if r.get("timing", {}).get("sql_gen_ms") is not None]
    tok_in = [r["tokens"]["in"] for r in records if r.get("tokens", {}).get("in") is not None]
    tok_out = [r["tokens"]["out"] for r in records if r.get("tokens", {}).get("out") is not None]
    total_cost = round(sum(r.get("tokens", {}).get("cost_usd", 0.0) for r in records), 6)

    by_diff = {}
    groups: dict[str, list[dict]] = defaultdict(list)
    for r in records:
        groups[r.get("dificuldade") or "indefinido"].append(r)
    for diff in ("facil", "medio", "dificil"):
        sub = groups.get(diff, [])
        if not sub:
            continue
        sn = len(sub)
        sv = sum(1 for r in sub if r["metrics_tau0"]["vsr"])
        se0 = sum(1 for r in sub if r["metrics_tau0"]["ex_resposta"])
        se5 = sum(1 for r in sub if r["metrics_tau005"]["ex_resposta"])
        by_diff[diff] = {
            "n": sn,
            "vsr_count": sv,
            "vsr_pct": round(sv / sn * 100.0, 2),
            "ef_tau0_count": se0,
            "ef_tau0_pct": round(se0 / sn * 100.0, 2),
            "ef_tau0_wilson_95": list(wilson_ci(se0, sn)),
            "ef_tau005_count": se5,
            "ef_tau005_pct": round(se5 / sn * 100.0, 2),
        }

    return {
        "experiment": name,
        "model": model,
        "prompt_variant": prompt_variant,
        "n": n,
        "vsr_count": vsr_cnt,
        "vsr_pct": round(vsr_cnt / n * 100.0, 2),
        "vsr_wilson_95": list(wilson_ci(vsr_cnt, n)),
        "ef_tau0_count": ef0_cnt,
        "ef_tau0_pct": round(ef0_cnt / n * 100.0, 2),
        "ef_tau0_wilson_95": list(wilson_ci(ef0_cnt, n)),
        "ef_tau005_count": ef5_cnt,
        "ef_tau005_pct": round(ef5_cnt / n * 100.0, 2),
        "ex_strict_count": ex_strict_cnt,
        "ex_strict_pct": round(ex_strict_cnt / n * 100.0, 2),
        "avg_gen_ms": round(statistics.mean(gen_ms), 2) if gen_ms else 0.0,
        "median_gen_ms": round(statistics.median(gen_ms), 2) if gen_ms else 0.0,
        "avg_sql_ms": round(statistics.mean(sql_ms), 2) if sql_ms else 0.0,
        "avg_tokens_in": round(statistics.mean(tok_in), 1) if tok_in else 0.0,
        "avg_tokens_out": round(statistics.mean(tok_out), 1) if tok_out else 0.0,
        "total_cost_usd": total_cost,
        "by_dificuldade": by_diff,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Executa Holdout do Lote II (N=30, Prompt A vs B)")
    parser.add_argument("--dataset", default=str(DEFAULT_DATASET))
    parser.add_argument("--ref-dir", default=str(DEFAULT_REF_DIR))
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    cfg = load_config()
    golden = load_golden(Path(args.dataset))
    ref_dir = Path(args.ref_dir)

    if args.dry_run:
        for name, model, pvar in EXPERIMENTS:
            sp, _ = load_prompt(pvar, cfg)
            est_tok = estimate_tokens(sp)
            bt = BudgetTracker(EXPERIMENTOS_ROOT / name / "_dry_budget.json", 15.0, 10.0, cfg["model_pricing"])
            cost = bt.estimate_call_cost(model, est_tok + 100, 400) * len(golden)
            print(f"[DRY-RUN] {name:22s} | {model:13s} | {pvar:14s} | ~{est_tok} tok | est US$ {cost:.2f}")
        return

    from openai import OpenAI

    client = OpenAI(api_key=resolve_openai_key())
    all_summaries: dict[str, dict] = {}
    all_records: dict[str, dict[str, dict]] = {}

    for name, model, pvar in EXPERIMENTS:
        print(f"\n================ {name} ({model} | {pvar}) ================")
        system_prompt, prompt_path = load_prompt(pvar, cfg)
        out_dir = EXPERIMENTOS_ROOT / name
        out_dir.mkdir(parents=True, exist_ok=True)
        ckpt_path = out_dir / "checkpoint.jsonl"
        budget_path = out_dir / "budget_state.json"
        gen_dir = out_dir / "generated_results"
        gen_dir.mkdir(parents=True, exist_ok=True)

        budget = BudgetTracker(budget_path, budget_limit_usd(cfg), 10.0, cfg["model_pricing"])
        completed = load_completed_ids(ckpt_path) if args.resume else set()
        if not args.resume and ckpt_path.exists():
            ckpt_path.unlink()

        meta = {
            "experiment": name,
            "started_at": datetime.now().isoformat(),
            "model": model,
            "prompt_variant": pvar,
            "prompt_file": str(prompt_path),
            "dataset": str(args.dataset),
            "temperature": cfg["openai"]["temperature"],
            "n": len(golden),
        }
        (out_dir / "experiment_meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")

        for row in golden:
            tid = str(row["id_teste"])
            if tid in completed:
                continue

            ref_payload = json.loads((ref_dir / f"{int(tid):03d}.json").read_text(encoding="utf-8"))
            ref_rows = ref_payload.get("rows") or []

            gen = call_llm(
                client,
                system_prompt=system_prompt,
                model=model,
                question=row["input_usuario"],
                temperature=cfg["openai"]["temperature"],
                timeout=cfg["openai"]["timeout_seconds"],
                max_retries=cfg["execution"]["max_retries_openai"],
            )
            cost = budget.register_usage(
                model,
                gen.get("tokens_in", 0),
                gen.get("tokens_out", 0),
                {"id_teste": tid},
            )
            gen_sql = (gen.get("query_sql") or "").strip()
            gen_res = (
                execute_query_local(gen_sql)
                if gen_sql
                else {"ok": False, "data": [], "elapsed_ms": 0.0, "error": gen.get("error")}
            )
            gen_rows = gen_res.get("data") or []

            (gen_dir / f"{int(tid):03d}.json").write_text(
                json.dumps(
                    {
                        "id_teste": tid,
                        "sql": gen_sql,
                        "ok": gen_res.get("ok"),
                        "error": gen_res.get("error"),
                        "row_count": len(gen_rows),
                        "rows": gen_rows,
                    },
                    ensure_ascii=False,
                    indent=2,
                ),
                encoding="utf-8",
            )

            tables_exp = [t.strip() for t in (row.get("tabelas_esperadas") or "").split(",") if t.strip()]
            conds = [c.strip() for c in (row.get("condicao_esperada") or "").split(",") if c.strip()]

            m0 = compute_metrics(
                gen_rows,
                ref_rows,
                vsr=bool(gen_res.get("ok")),
                sql_generated=gen_sql,
                expected_tables=tables_exp,
                conditions=conds,
                espera_dados=row.get("espera_dados", "sim"),
                colunas_resposta=row.get("colunas_resposta", ""),
                tau=0.0,
            ).to_dict()
            m5 = compute_metrics(
                gen_rows,
                ref_rows,
                vsr=bool(gen_res.get("ok")),
                sql_generated=gen_sql,
                expected_tables=tables_exp,
                conditions=conds,
                espera_dados=row.get("espera_dados", "sim"),
                colunas_resposta=row.get("colunas_resposta", ""),
                tau=0.005,
            ).to_dict()

            rec = {
                "status": "completed",
                "id_teste": tid,
                "dificuldade": row["dificuldade"],
                "categoria": row["categoria"],
                "input_usuario": row["input_usuario"],
                "model": model,
                "prompt_variant": pvar,
                "metrics_tau0": m0,
                "metrics_tau005": m5,
                "timing": {
                    "gen_ms": gen.get("gen_ms"),
                    "sql_gen_ms": gen_res.get("elapsed_ms"),
                },
                "tokens": {
                    "in": gen.get("tokens_in"),
                    "out": gen.get("tokens_out"),
                    "cost_usd": round(cost, 6),
                },
                "query_referencia": row["query_referencia"],
                "query_gerada": gen_sql,
                "erro_sql_gerado": gen_res.get("error"),
                "finished_at": datetime.now().isoformat(),
            }
            append_checkpoint(ckpt_path, rec)
            print(
                f"  [{tid}] ({row['dificuldade']:7s}) VSR={'OK' if m0['vsr'] else 'ER'} "
                f"EF0={'OK' if m0['ex_resposta'] else 'NO'} EF5={'OK' if m5['ex_resposta'] else 'NO'} "
                f"({gen.get('gen_ms', 0)/1000:.1f}s | US$ {cost:.4f})"
            )

        recs = [r for r in read_all_checkpoints(ckpt_path) if r.get("status") == "completed"]
        summary = summarize_experiment(name, model, pvar, recs)
        (out_dir / "metrics_summary_holdout.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        all_summaries[name] = summary
        all_records[name] = {str(r["id_teste"]): r for r in recs}

    ra, rb = all_records["h1_holdout_prompt_a"], all_records["h2_holdout_prompt_b"]
    fixes = sorted(tid for tid in rb if (not ra[tid]["metrics_tau0"]["ex_resposta"]) and rb[tid]["metrics_tau0"]["ex_resposta"])
    regs = sorted(tid for tid in rb if ra[tid]["metrics_tau0"]["ex_resposta"] and (not rb[tid]["metrics_tau0"]["ex_resposta"]))
    paired = {
        "prompt_a_vs_prompt_b": {
            "fixes_count": len(fixes),
            "fixes_ids": fixes,
            "regressions_count": len(regs),
            "regressions_ids": regs,
            "net_gain": len(fixes) - len(regs),
            "mcnemar_exact_p": mcnemar_exact(len(fixes), len(regs)),
        }
    }

    report = {
        "generated_at": datetime.now().isoformat(),
        "dataset": str(args.dataset),
        "experiments": all_summaries,
        "paired_mcnemar_tau0": paired,
    }
    out_report = EXPERIMENTOS_ROOT / "holdout_v1_comparison.json"
    out_report.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print("\n================ CONSOLIDADO HOLDOUT LOTE II (tau=0) ================")
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
