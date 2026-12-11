"""Monta o rascunho do ADR 009 a partir dos registros da fase (FR-005, FR-020, FR-021, FR-022).

Aplica a regra de decisão do FR-020, confere as evidências mínimas do FR-021 e gera
`docs/adr/009-viabilidade-fase-0.md` com o conteúdo obrigatório do FR-022. As partes que
dependem de julgamento (consequências, alternativas, revisão das capturas) ficam marcadas.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

from spikes import janelas, recursos, registro
from spikes.config import (
    ADR,
    EVIDENCIAS,
    P3,
    RESULTADOS,
    V1,
    V2,
    V3,
    V4,
    VERIFICACOES,
    ler_json,
)
from spikes.log import Log

APROVADOS = {"aprovado", "aprovado_com_excecao"}
PENDENTE = "_(a preencher)_"

# Evidências mínimas por verificação (FR-021): trechos esperados no nome do arquivo.
EVIDENCIAS_MINIMAS: dict[str, list[str]] = {
    V1: ["V1-exec", "consulta"],
    V2: ["V2-exec", "comparacao"],
    V3: ["V3-exec", "eventos", "slot"],
    V4: ["V4-exec", "memoria", "picos"],
    P3: ["P3-exec"],
}


def decidir(vereditos: dict[str, str | None], metodo_v1: str | None = None) -> dict[str, Any]:
    """Regra do FR-020, aplicada na ordem. `vereditos` usa os ids das verificações."""
    v1, v2, v3, v4, p3 = (vereditos.get(x) for x in (V1, V2, V3, V4, P3))
    decisao: dict[str, Any] = {
        "regras": [],
        "caminho_analitico": "indefinido: há verificação sem veredito final",
        "caminho_quente": "Postgres no Azure (caminho principal)",
        "banco_fases_seguintes": "Postgres Flexible Server no Azure",
        "memoria": "limites atuais mantidos",
        "variacao_fr018": False,
        "emenda_prd": False,
    }
    if v2 == "reprovado":
        decisao |= {
            "caminho_analitico": "inviável no Free Edition: emenda ao PRD (FR-017)",
            "emenda_prd": True,
        }
        decisao["regras"].append(1)
    elif v1 == "reprovado" and v2 in APROVADOS:
        decisao["caminho_analitico"] = (
            "plano B do serving: Databricks grava no ADLS e uma função carrega no serving (FR-006)"
        )
        decisao["regras"].append(2)
    elif v1 in APROVADOS and v2 in APROVADOS:
        decisao["caminho_analitico"] = "caminho principal (ADR 006 mantido)"
        if metodo_v1 == "python-psycopg":
            decisao["variacao_fr018"] = True
            decisao["caminho_analitico"] += "; gravação por Python no driver, não JDBC (FR-018)"
        decisao["regras"].append(3)
    if v3 == "reprovado":
        decisao["caminho_quente"] = "plano B: banco em contêiner local no caminho quente"
        decisao["regras"].append(4)
    if p3 == "reprovado":
        decisao["banco_fases_seguintes"] = "plano B: banco em contêiner local (FR-007)"
        decisao["regras"].append(5)
    if v4 == "reprovado":
        decisao["memoria"] = "ajustar limites de memória e o modo de execução antes da fase 2"
        decisao["regras"].append(6)
    return decisao


def evidencias_faltando(manifesto: list[dict[str, Any]]) -> dict[str, list[str]]:
    nomes = [Path(item["arquivo"]).name for item in manifesto]
    faltando: dict[str, list[str]] = {}
    for vid, trechos in EVIDENCIAS_MINIMAS.items():
        prefixo, *tipos = trechos
        if registro.carregar(vid)["veredito"] == "pendente":
            continue
        doc = [n for n in nomes if n.startswith(prefixo)]
        ausentes = (
            [t for t in tipos if not any(t in n for n in doc)]
            if tipos
            else ([] if doc else ["captura do portal"])
        )
        if ausentes:
            faltando[vid] = ausentes
    if not (RESULTADOS / "janelas.json").exists():
        faltando["janelas"] = ["registro de abertura e fechamento"]
    return faltando


def _tabela(cabecalho: list[str], linhas: list[list[Any]]) -> str:
    def celula(valor: Any) -> str:
        return "—" if valor in (None, "") else str(valor).replace("|", "\\|")

    saida = ["| " + " | ".join(cabecalho) + " |", "|" + "---|" * len(cabecalho)]
    saida += ["| " + " | ".join(celula(v) for v in linha) + " |" for linha in linhas]
    return "\n".join(saida)


def montar() -> str:
    registros = {vid: registro.carregar(vid) for vid in VERIFICACOES}
    vereditos = {vid: r["veredito"] for vid, r in registros.items()}
    decisao = decidir(vereditos, registros[V1].get("metodo_adotado"))
    sonda = ler_json(RESULTADOS / "sonda-rede.json", {"execucoes": []})["execucoes"]
    inventario = recursos.carregar()
    manifesto = ler_json(EVIDENCIAS / "manifesto.json", [])
    faltando = evidencias_faltando(manifesto)

    partes = [
        "# ADR 009 — Viabilidade da fase 0",
        "",
        "- **Status**: proposto",
        f"- **Região usada**: {inventario.get('regiao') or PENDENTE}",
        "",
        "## Contexto",
        "",
        "A fase 0 testou as premissas da seção 9 do PRD antes de construir o CreditPulse: "
        "gravação do Databricks Free Edition no serving (V1), leitura do histórico no ADLS (V2), "
        "captura de mudanças do Postgres no Azure pelo Debezium local (V3), memória da stack "
        "local (V4) e gratuidade da conta do Azure (P3).",
        "",
        "## (a) Vereditos",
        "",
        _tabela(
            ["Verificação", "Veredito", "Método adotado", "Execuções válidas"],
            [
                [
                    vid,
                    r["veredito"],
                    r.get("metodo_adotado"),
                    sum(1 for e in r["execucoes"] if not e.get("descartada")),
                ]
                for vid, r in registros.items()
            ],
        ),
        "",
        "## (b) Métodos tentados e falhas (FR-016, FR-018)",
        "",
        _tabela(
            ["Verificação", "Execução", "Método", "Resultado", "Causa", "Erro"],
            [
                [
                    vid,
                    e["numero"],
                    e["metodo"],
                    "descartada"
                    if e.get("descartada")
                    else ("sucesso" if e["sucesso"] else "falha"),
                    e.get("classe_erro"),
                    (e.get("erro") or "")[:160],
                ]
                for vid in (V1, V2)
                for e in registros[vid]["execucoes"]
            ],
        ),
        "",
        "## (c) Exceções de privilégio (FR-011)",
        "",
        _tabela(
            ["Permissão", "Erro original", "Concedida em", "Revogada em"],
            [
                [
                    x["permissao"],
                    x["erro_original"][:160],
                    x.get("concedida_em"),
                    x.get("revogada_em"),
                ]
                for x in registros[V3].get("excecoes", [])
            ],
        )
        if registros[V3].get("excecoes")
        else "Nenhuma.",
        "",
        "## (d) Janelas de acesso amplo (FR-009, SC-010)",
        "",
        _tabela(
            ["Motivo", "Aberta em", "Fechada em", "Duração (min)", "Violação"],
            [
                [
                    j["motivo"],
                    j["aberta_em"],
                    j.get("fechada_em"),
                    j.get("duracao_min"),
                    "sim" if j.get("violacao") else "não",
                ]
                for j in janelas.carregar()
            ],
        ),
        "",
        "## (e) Conta do Databricks verificada (FR-020) e sonda de rede",
        "",
        _tabela(
            ["Execução", "Conta verificada", "Postgres DNS/TCP", "ADLS DNS/TCP"],
            [
                [
                    s["numero"],
                    "sim" if s["conta_verificada"] else "não",
                    f"{s['postgres']['dns']}/{s['postgres']['tcp']}",
                    f"{s['adls']['dns']}/{s['adls']['tcp']}",
                ]
                for s in sonda
            ],
        )
        if sonda
        else PENDENTE,
        "",
        "## (f) Decisão (regra do FR-020)",
        "",
        f"- Regras aplicadas: {', '.join(map(str, decisao['regras'])) or 'nenhuma ainda'}",
        f"- Caminho analítico: {decisao['caminho_analitico']}",
        f"- Caminho quente: {decisao['caminho_quente']}",
        f"- Banco nas fases seguintes: {decisao['banco_fases_seguintes']}",
        f"- Memória da stack local: {decisao['memoria']}",
        "",
    ]
    if decisao["emenda_prd"]:
        partes += [
            "### Alternativas e emenda ao PRD (FR-017)",
            "",
            f"Causa da reprovação da leitura: {PENDENTE}",
            "",
            _tabela(["Alternativa", "Prós", "Contras"], [[PENDENTE, PENDENTE, PENDENTE]]),
            "",
            "A emenda ao PRD MUST ser aprovada antes do início da fase 1.",
            "",
        ]
    partes += [
        "## Consequências para as fases seguintes",
        "",
        PENDENTE,
        "",
        "## (g) Recursos criados e removidos e custo (FR-013, SC-008)",
        "",
        _tabela(
            ["Recurso", "Tipo", "Criado em", "Removido em", "Custo (US$)"],
            [
                [r["nome"], r["tipo"], r["criado_em"], r.get("removido_em"), r.get("custo_usd")]
                for r in inventario["recursos"]
            ],
        ),
        "",
        f"- Horas de servidor de banco somadas: "
        f"{round(recursos.vida_do_servidor().total_seconds() / 3600, 2)}",
        f"- Custo total da fase (relatório do Azure, ≥ 48 h após a remoção): {PENDENTE}",
        "",
        "Eventos de infraestrutura:",
        "",
        _tabela(
            ["Momento", "Tipo", "Detalhe"],
            [[e["momento"], e["tipo"], e["detalhe"][:160]] for e in inventario["eventos"]],
        )
        if inventario["eventos"]
        else "Nenhum.",
        "",
        "## (h) Checklist de evidências (FR-015)",
        "",
        _tabela(
            ["Arquivo", "Execução", "Revisado em", "Resultado"],
            [
                [m["arquivo"], m.get("execucao"), m.get("revisado_em") or PENDENTE, PENDENTE]
                for m in manifesto
            ],
        )
        if manifesto
        else "Rode `make spike-higienizar` antes do `make spike-adr`.",
        "",
        "### Evidências mínimas (FR-021)",
        "",
        "\n".join(f"- {vid}: falta {', '.join(itens)}" for vid, itens in faltando.items())
        if faltando
        else "Todas presentes.",
        "",
    ]
    return "\n".join(partes)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sobrescrever",
        action="store_true",
        help="substitui o ADR existente (perde o que foi preenchido à mão)",
    )
    args = parser.parse_args(argv)
    log = Log()
    if ADR.exists() and not args.sobrescrever:
        log.erro("o ADR já existe; use --sobrescrever para gerar de novo", arquivo="docs/adr")
        return 2
    ADR.parent.mkdir(parents=True, exist_ok=True)
    ADR.write_text(montar(), encoding="utf-8", newline="\n")
    log.info("rascunho do ADR gerado", arquivo="docs/adr/009-viabilidade-fase-0.md")
    return 0


if __name__ == "__main__":
    sys.exit(main())
