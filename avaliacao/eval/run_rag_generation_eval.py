#!/usr/bin/env python3
"""
Avaliação da etapa de geração (síntese normativa) do subsistema RAG.

Seleciona de forma reprodutível (seed fixa) uma amostra estratificada de n=20
perguntas do checkpoint do RAG híbrido (golden v1.3: todos os 8 itens do estrato
'tematico' + 12 sorteados uniformemente dentre os 32 de 'com_numero'), gera a
resposta em linguagem natural com o orquestrador (GPT-4o) a partir dos top-5
trechos recuperados e avalia fidelidade textual / alucinações com juiz automático
(GPT-4.1-mini), além de exportar relatório legível para conferência humana.

Uso:
  python eval/run_rag_generation_eval.py
  python eval/run_rag_generation_eval.py --dry-run
  python eval/run_rag_generation_eval.py --resume
"""

from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import sys
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from eval.lib.budget import BudgetTracker
from eval.lib.config_loader import budget_limit_usd, load_config
from eval.lib.paths import EXPERIMENTOS_ROOT, REPO_ROOT

ORCHESTRATOR_PROMPT = REPO / "eval" / "prompts" / "orchestrator_master.txt"
RAG_JUDGE_PROMPT = REPO / "eval" / "prompts" / "rag_judge_rubric.txt"
DEFAULT_RAG_CHECKPOINT = (
    EXPERIMENTOS_ROOT / "rag_golden_v13_hibrido" / "checkpoint_rag.jsonl"
)


def wilson_ci(successes: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n <= 0:
        return (0.0, 0.0)
    p = successes / n
    denom = 1.0 + z**2 / n
    center = (p + z**2 / (2.0 * n)) / denom
    margin = (z / denom) * ((p * (1.0 - p) / n + z**2 / (4.0 * n**2)) ** 0.5)
    return (round(max(0.0, center - margin) * 100.0, 2), round(min(1.0, center + margin) * 100.0, 2))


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


def load_stratified_sample(
    checkpoint_path: Path,
    *,
    n_com_numero: int = 12,
    seed: int = 42,
) -> list[dict]:
    rows = [
        json.loads(line)
        for line in checkpoint_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    tematico = [r for r in rows if r.get("estrato") == "tematico"]
    com_numero = [r for r in rows if r.get("estrato") == "com_numero"]
    rng = random.Random(seed)
    sampled_num = sorted(rng.sample(com_numero, min(n_com_numero, len(com_numero))), key=lambda x: x["id"])
    return sampled_num + tematico


def format_retrieved_chunks(retrieved: list[dict], max_chunks: int = 5) -> list[dict]:
    chunks = []
    for item in retrieved[:max_chunks]:
        payload = item.get("payload") or {}
        chunks.append(
            {
                "rank": item.get("rank"),
                "source": payload.get("source") or item.get("label") or "Diário Oficial de Caeté",
                "tipo_ato": payload.get("tipo_ato") or "",
                "page_content": (payload.get("page_content") or "").strip(),
            }
        )
    return chunks


def build_orchestrator_user(question: str, chunks: list[dict]) -> str:
    sources = sorted({c["source"] for c in chunks if c.get("source")})
    return json.dumps(
        {
            "pergunta_usuario": question,
            "ferramenta_acionada": "DIARIO_OFICIAL_RAG",
            "trechos_recuperados": chunks,
            "fontes_utilizadas": sources,
            "instrucao": (
                "Os trechos abaixo ja foram recuperados do Diario Oficial pela ferramenta RAG. "
                "Formule a resposta final ao cidadao seguindo seu protocolo. "
                "Baseie-se ESTRITAMENTE nos trechos fornecidos, sem inventar ou completar "
                "dispositivos ausentes do texto. Se o trecho for parcial, informe isso."
            ),
        },
        ensure_ascii=False,
        indent=2,
    )


def build_judge_user(question: str, expected_doc: str, chunks: list[dict], response: str) -> str:
    return json.dumps(
        {
            "pergunta_cidadao": question,
            "ato_esperado_referencia": expected_doc,
            "trechos_recuperados": chunks,
            "resposta_gerada": response,
        },
        ensure_ascii=False,
        indent=2,
    )


def summarize(traces: list[dict], *, seed: int, orch_model: str, judge_model: str) -> dict:
    def _agg(items: list[dict]) -> dict:
        n = len(items)
        if n == 0:
            return {"n": 0}
        verdicts = Counter(t["judge_phase"].get("veredito") for t in items)
        jar_ok = verdicts["correto"] + verdicts["parcialmente_correto"]
        strict_ok = verdicts["correto"]
        halluc = sum(1 for t in items if t["judge_phase"].get("alucinacao_detectada") is True)
        dims = ("fidelidade_textual", "adequacao_semantica", "completude", "clareza_cidadao")
        avg_scores = {}
        for d in dims:
            vals = [
                float(t["judge_phase"]["scores"][d])
                for t in items
                if isinstance(t["judge_phase"].get("scores"), dict) and d in t["judge_phase"]["scores"]
            ]
            avg_scores[d] = round(statistics.mean(vals), 2) if vals else None
        orch_ms = [t["orchestrator_phase"]["timing_ms"] for t in items]
        return {
            "n": n,
            "verdicts": dict(verdicts),
            "jar_pct": round(jar_ok / n * 100.0, 2),
            "jar_count": jar_ok,
            "jar_wilson_95": list(wilson_ci(jar_ok, n)),
            "strict_correto_pct": round(strict_ok / n * 100.0, 2),
            "strict_correto_count": strict_ok,
            "strict_wilson_95": list(wilson_ci(strict_ok, n)),
            "alucinacao_count": halluc,
            "alucinacao_pct": round(halluc / n * 100.0, 2),
            "avg_scores": avg_scores,
            "avg_orch_ms": round(statistics.mean(orch_ms), 2),
            "median_orch_ms": round(statistics.median(orch_ms), 2),
        }

    by_estrato = {}
    for est in ("com_numero", "tematico"):
        sub = [t for t in traces if t.get("estrato") == est]
        if sub:
            by_estrato[est] = _agg(sub)

    return {
        "experiment": "rag_gen_eval_v13_n20",
        "seed": seed,
        "orchestrator_model": orch_model,
        "judge_model": judge_model,
        "generated_at": datetime.now().isoformat(),
        "overall": _agg(traces),
        "by_estrato": by_estrato,
        "total_cost_usd": round(sum(t.get("total_cost_usd", 0.0) for t in traces), 6),
    }


def write_audit_markdown(out_path: Path, traces: list[dict], summary: dict) -> None:
    ov = summary["overall"]
    lines = [
        "# Auditoria de Geração Normativa (RAG — Golden v1.3, n=20)",
        "",
        f"- **Orquestrador:** `{summary['orchestrator_model']}` | **Juiz:** `{summary['judge_model']}` | **Seed:** `{summary['seed']}`",
        f"- **JAR (correto + parcialmente_correto):** {ov['jar_count']}/{ov['n']} ({ov['jar_pct']}%, IC 95%: {ov['jar_wilson_95'][0]}--{ov['jar_wilson_95'][1]}%)",
        f"- **Estritamente correto:** {ov['strict_correto_count']}/{ov['n']} ({ov['strict_correto_pct']}%, IC 95%: {ov['strict_wilson_95'][0]}--{ov['strict_wilson_95'][1]}%)",
        f"- **Alucinações detectadas pelo juiz:** {ov['alucinacao_count']}/{ov['n']} ({ov['alucinacao_pct']}%)",
        f"- **Likert (médias):** {ov['avg_scores']}",
        f"- **Custo total:** US$ {summary['total_cost_usd']:.4f}",
        "",
        "---",
        "",
    ]
    for t in traces:
        jp = t["judge_phase"]
        lines.extend(
            [
                f"## [{t['id']}] ({t['estrato']}) {t['pergunta']}",
                f"- **Ato esperado:** {t['doc_id_esperado']} (rank hit: {t['rank_hit']})",
                f"- **Veredito:** `{jp.get('veredito')}` | **Alucinação:** `{jp.get('alucinacao_detectada')}` | **Scores:** `{jp.get('scores')}`",
                f"- **Justificativa juiz:** {jp.get('justificativa')}",
                "",
                "**Resposta gerada:**",
                "",
                t["orchestrator_phase"]["response"].strip(),
                "",
                "---",
                "",
            ]
        )
    out_path.write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Avaliação da geração normativa (RAG)")
    parser.add_argument("--experiment", default="rag_gen_eval_v13_n20")
    parser.add_argument("--checkpoint", default=str(DEFAULT_RAG_CHECKPOINT))
    parser.add_argument("--n-com-numero", type=int, default=12)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--orchestrator-model", default="gpt-4o")
    parser.add_argument("--judge-model", default="gpt-4.1-mini")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    cfg = load_config()
    sample = load_stratified_sample(
        Path(args.checkpoint),
        n_com_numero=args.n_com_numero,
        seed=args.seed,
    )
    print(f"Amostra RAG geração: n={len(sample)} (seed={args.seed})")
    for s in sample:
        print(f"  [{s['id']}] ({s['estrato']}) {s['pergunta'][:72]}")

    if args.dry_run:
        return

    from openai import OpenAI

    out_dir = EXPERIMENTOS_ROOT / args.experiment
    out_dir.mkdir(parents=True, exist_ok=True)
    trace_path = out_dir / "rag_gen_trace.jsonl"
    budget_path = out_dir / "budget_state.json"

    done: dict[str, dict] = {}
    if args.resume and trace_path.exists():
        for line in trace_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rec = json.loads(line)
                done[str(rec["id"])] = rec

    orch_sys = ORCHESTRATOR_PROMPT.read_text(encoding="utf-8")
    judge_sys = RAG_JUDGE_PROMPT.read_text(encoding="utf-8")
    client = OpenAI(api_key=resolve_openai_key())
    budget = BudgetTracker(budget_path, budget_limit_usd(cfg), 10.0, cfg["model_pricing"])

    all_traces: list[dict] = list(done.values())

    for item in sample:
        iid = str(item["id"])
        if iid in done:
            continue

        chunks = format_retrieved_chunks(item.get("retrieved") or [], max_chunks=5)
        orch_user = build_orchestrator_user(item["pergunta"], chunks)

        est = budget.estimate_call_cost(args.orchestrator_model, 3500, 700) + budget.estimate_call_cost(
            args.judge_model, 3500, 300
        )
        if not budget.can_afford(est):
            print("[LIMITE] Orçamento atingido.")
            sys.exit(2)

        t0 = time.perf_counter()
        orch_resp = client.chat.completions.create(
            model=args.orchestrator_model,
            temperature=0.3,
            messages=[
                {"role": "system", "content": orch_sys},
                {"role": "user", "content": orch_user},
            ],
            timeout=cfg["openai"]["timeout_seconds"],
        )
        orch_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        natural = orch_resp.choices[0].message.content or ""
        u1 = orch_resp.usage
        cost1 = budget.register_usage(
            args.orchestrator_model,
            u1.prompt_tokens if u1 else 0,
            u1.completion_tokens if u1 else 0,
            {"id": iid, "step": "rag_orchestrator"},
        )

        judge_user = build_judge_user(item["pergunta"], item["doc_id_esperado"], chunks, natural)
        t1 = time.perf_counter()
        judge_resp = client.chat.completions.create(
            model=args.judge_model,
            temperature=0.0,
            response_format={"type": "json_object"},
            messages=[
                {"role": "system", "content": judge_sys},
                {"role": "user", "content": judge_user},
            ],
            timeout=cfg["openai"]["timeout_seconds"],
        )
        judge_ms = round((time.perf_counter() - t1) * 1000.0, 2)
        judge_raw = judge_resp.choices[0].message.content or "{}"
        u2 = judge_resp.usage
        cost2 = budget.register_usage(
            args.judge_model,
            u2.prompt_tokens if u2 else 0,
            u2.completion_tokens if u2 else 0,
            {"id": iid, "step": "rag_judge"},
        )
        try:
            judge_parsed = json.loads(judge_raw)
        except json.JSONDecodeError:
            judge_parsed = {"veredito": "erro_parse", "alucinacao_detectada": None, "raw": judge_raw}

        trace = {
            "id": iid,
            "estrato": item.get("estrato"),
            "pergunta": item["pergunta"],
            "doc_id_esperado": item["doc_id_esperado"],
            "rank_hit": item.get("rank_hit"),
            "n_chunks": len(chunks),
            "orchestrator_phase": {
                "model": args.orchestrator_model,
                "response": natural,
                "tokens_in": u1.prompt_tokens if u1 else 0,
                "tokens_out": u1.completion_tokens if u1 else 0,
                "timing_ms": orch_ms,
                "cost_usd": round(cost1, 6),
            },
            "judge_phase": {
                "model": args.judge_model,
                "veredito": judge_parsed.get("veredito"),
                "alucinacao_detectada": judge_parsed.get("alucinacao_detectada"),
                "scores": judge_parsed.get("scores"),
                "justificativa": judge_parsed.get("justificativa"),
                "tokens_in": u2.prompt_tokens if u2 else 0,
                "tokens_out": u2.completion_tokens if u2 else 0,
                "timing_ms": judge_ms,
                "cost_usd": round(cost2, 6),
            },
            "total_cost_usd": round(cost1 + cost2, 6),
            "finished_at": datetime.now().isoformat(),
        }
        with trace_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(trace, ensure_ascii=False) + "\n")
        all_traces.append(trace)
        print(
            f"  [{iid}] ({item.get('estrato')}) veredito={judge_parsed.get('veredito')} "
            f"aluc={judge_parsed.get('alucinacao_detectada')} | US$ {cost1+cost2:.4f}"
        )

    all_traces.sort(key=lambda x: x["id"])
    summary = summarize(
        all_traces,
        seed=args.seed,
        orch_model=args.orchestrator_model,
        judge_model=args.judge_model,
    )
    (out_dir / "rag_gen_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    write_audit_markdown(out_dir / "rag_gen_audit.md", all_traces, summary)
    print("\n=== RESUMO RAG GERAÇÃO ===")
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
