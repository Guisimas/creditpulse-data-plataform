"""Conferência dos alertas de rajada e de concentração de uma sessão ao vivo.

Uso: python -m flink.alertas [--desde AAAA-MM-DD] [--ate AAAA-MM-DD]
                              [--marcadas ARQUIVO ...] [--saida ARQUIVO]

1. Recalcula, com a mesma semente e as mesmas funções do simulador (`simulator.dominio.rajadas`),
   a agenda das rajadas dos dias ao vivo (por padrão, os dias fechados depois do fim do
   histórico) e o período de concentração ao vivo.
2. Descobre no `oltp` (papel `debezium`) a entidade de cada rajada: o cliente ou o dispositivo
   com o número de propostas da rajada dentro da janela agendada.
3. Casa cada rajada com os alertas `VELOCITY_CHECK` de `serving.alerta` pela entidade e pela
   sobreposição de janela, e confere o `alerta_id` (UUID v5 sobre o `cliente_id`, nunca o CPF).
   Alerta de rajada sem rajada sobreposta é falso; a meta é menos de 1 por hora simulada.
   As rajadas provocadas de propósito (saídas de `make rajada-marcada`) entram em `--marcadas`:
   também precisam ter gerado alerta, e o alerta delas não conta como falso.
4. Confere que o período de concentração gerou alerta para o segmento injetado e nenhum outro
   segmento recebeu alerta de concentração no período.

Relatório em `docs/evidencias/fase-3/alertas-sessao.json`; saída 0 só se `ok`.
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from flink.log_json import Log

NAMESPACE = uuid.UUID("a6b58a31-3e04-5193-8bea-05dc99f151dc")  # o mesmo do Ids.java
EVIDENCIA = Path(__file__).resolve().parents[1] / "docs" / "evidencias" / "fase-3" / \
    "alertas-sessao.json"
META_FALSOS_POR_HORA = 1.0
FOLGA = timedelta(minutes=10)  # a janela do alerta pode começar antes da primeira proposta

log = Log("flink")


def alerta_id(tipo: str, entidade: str, janela: str) -> str:
    """O mesmo UUID v5 do `Ids.alertaId`."""
    return str(uuid.uuid5(NAMESPACE, f"{tipo}|{entidade}|{janela}"))


def mascarar_cpf(cpf: str) -> str:
    digitos = "".join(c for c in cpf if c.isdigit())
    if len(digitos) != 11:
        return "***.***.***-**"
    return f"***.{digitos[3:6]}.{digitos[6:9]}-**"


def _utc(v: datetime) -> datetime:
    return v.replace(tzinfo=UTC) if v.tzinfo is None else v.astimezone(UTC)


# ------------------------------------------------------------------ agenda (simulador)


@dataclass
class RajadaAgendada:
    dia: date
    indice: int
    tipo: str
    propostas: int
    inicio: datetime
    fim: datetime
    entidade: str | None = None  # cliente_id ou dispositivo_id, descoberto no banco
    cpf_mascarado: str | None = None
    alertas: list[str] = field(default_factory=list)
    marcada: bool = False  # provocada por `make rajada-marcada`, fora da agenda do simulador

    @property
    def rotulo(self) -> str:
        return f"marcada#{self.indice}" if self.marcada else f"{self.dia}#{self.indice}"


def agenda_rajadas(cfg: Mapping[str, Any], dias: Iterable[date]) -> list[RajadaAgendada]:
    """Os mesmos sorteios de `Originador._rajada`: o início e a janela de cada rajada."""
    from simulator.aleatorio import gerador
    from simulator.dominio.propostas import instante
    from simulator.dominio.rajadas import rajadas_do_dia

    agenda = []
    for dia in dias:
        for r in rajadas_do_dia(cfg, dia):
            rng = gerador(cfg["semente"], "rajada", dia, r.indice)
            inicio = rng.uniform(8 * 3600, 20 * 3600)
            janela = r.janela_minutos * 60 - 1
            agenda.append(RajadaAgendada(dia, r.indice, r.tipo, r.propostas,
                                         _utc(instante(dia, inicio)),
                                         _utc(instante(dia, inicio + janela))))
    return agenda


def ler_marcadas(caminhos: Iterable[Path]) -> list[RajadaAgendada]:
    """As saídas de `simulator.rajada_marcada`, com a entidade já conhecida."""
    marcadas = []
    for i, caminho in enumerate(caminhos):
        try:
            d = json.loads(caminho.read_text(encoding="utf-8"))
            inicio, fim = (_utc(datetime.fromisoformat(d[c])) for c in ("inicio", "fim"))
            marcadas.append(RajadaAgendada(inicio.date(), i, d["tipo"], d["propostas"], inicio, fim,
                                           entidade=d["entidade_id"], marcada=True))
        except (OSError, ValueError, KeyError, TypeError) as erro:
            raise ValueError(f"rajada marcada ilegível em {caminho}: "
                             f"{type(erro).__name__}") from None
    return marcadas


def periodo_concentracao(cfg: Mapping[str, Any]) -> dict[str, Any] | None:
    from simulator.configuracao import fim_do_historico

    cv = cfg.get("concentracao_ao_vivo")
    if cv is None:
        return None
    fim = fim_do_historico(cfg)
    return {"segmento": f"{cv['uf']}/{cv['modalidade']}",
            "inicio": fim + timedelta(days=cv["inicio_dia"]),
            "fim": fim + timedelta(days=cv["fim_dia"])}


# ------------------------------------------------------------------ comparação (pura)


@dataclass
class Alerta:
    alerta_id: str
    tipo: str
    entidade_tipo: str
    entidade_id: str
    janela_inicio: datetime | None
    janela_fim: datetime | None


def _sobrepoe(a_ini, a_fim, b_ini, b_fim) -> bool:
    return a_ini <= b_fim and b_ini <= a_fim


def casar_rajadas(agenda: list[RajadaAgendada], alertas: list[Alerta]) -> dict[str, Any]:
    velocity = [a for a in alertas if a.tipo == "VELOCITY_CHECK"]
    usados: set[str] = set()
    ids_errados = []
    for r in agenda:
        for a in velocity:
            if a.janela_inicio is None or a.janela_fim is None:
                continue
            esperado = r.cpf_mascarado if r.tipo == "cpf" else r.entidade
            if a.entidade_tipo != r.tipo or a.entidade_id != esperado:
                continue
            if not _sobrepoe(_utc(a.janela_inicio) - FOLGA, _utc(a.janela_fim), r.inicio, r.fim):
                continue
            r.alertas.append(a.alerta_id)
            usados.add(a.alerta_id)
            janela = _utc(a.janela_inicio).strftime("%Y-%m-%dT%H:%M:%S")
            if r.entidade and alerta_id("VELOCITY_CHECK", f"{r.tipo}:{r.entidade}",
                                        janela) != a.alerta_id:
                ids_errados.append(a.alerta_id)
    falsos = [a.alerta_id for a in velocity if a.alerta_id not in usados]
    return {"falsos": falsos, "ids_divergentes": ids_errados}


def conferir_concentracao(periodo: dict[str, Any] | None, alertas: list[Alerta],
                          dias: list[date]) -> dict[str, Any]:
    concentracao = [a for a in alertas if a.tipo == "CONCENTRACAO"]
    if periodo is None or not dias or periodo["inicio"] > dias[-1] or periodo["fim"] < dias[0]:
        return {"periodo": periodo, "na_sessao": False, "alertas_segmento": [],
                "outros_segmentos": [a.entidade_id for a in concentracao], "ok": not concentracao}
    do_segmento = [a.alerta_id for a in concentracao if a.entidade_id == periodo["segmento"]]
    outros = sorted({a.entidade_id for a in concentracao if a.entidade_id != periodo["segmento"]})
    return {"periodo": periodo, "na_sessao": True, "alertas_segmento": do_segmento,
            "outros_segmentos": outros, "ok": len(do_segmento) == 1 and not outros}


def relatorio(agenda: list[RajadaAgendada], alertas: list[Alerta], dias: list[date],
              periodo: dict[str, Any] | None, alertas_retrato: int) -> dict[str, Any]:
    casamento = casar_rajadas(agenda, alertas)
    horas = 24 * len(dias)
    falsos_por_hora = len(casamento["falsos"]) / horas if horas else 0.0
    sem_alerta = [r.rotulo for r in agenda if not r.alertas]
    concentracao = conferir_concentracao(periodo, alertas, dias)
    ok = (not sem_alerta and falsos_por_hora < META_FALSOS_POR_HORA
          and not casamento["ids_divergentes"] and alertas_retrato == 0 and concentracao["ok"])
    return {
        "dias": [str(d) for d in dias],
        "horas_simuladas": horas,
        "rajadas": [{**asdict(r), "dia": str(r.dia), "inicio": r.inicio.isoformat(),
                     "fim": r.fim.isoformat()} for r in agenda],
        "rajadas_sem_alerta": sem_alerta,
        "alertas_falsos": casamento["falsos"],
        "falsos_por_hora_simulada": round(falsos_por_hora, 3),
        "ids_divergentes": casamento["ids_divergentes"],
        "alertas_no_retrato": alertas_retrato,
        "concentracao": {**concentracao, "periodo": None if periodo is None else {
            k: str(v) for k, v in periodo.items()}},
        "ok": ok,
    }


# ------------------------------------------------------------------ leituras


def entidades_das_rajadas(dsn: str, agenda: list[RajadaAgendada]) -> None:
    """Descobre a entidade das rajadas do simulador e o CPF mascarado de todas."""
    import psycopg

    marcadas = [r.entidade for r in agenda if r.marcada]
    with psycopg.connect(dsn, autocommit=True) as conn:
        for r in agenda:
            if not r.marcada:
                coluna = "cliente_id" if r.tipo == "cpf" else "dispositivo_id"
                linha = conn.execute(
                    f"SELECT {coluna}::TEXT, count(*) FROM core.proposta "
                    f"WHERE criado_em BETWEEN %s AND %s AND {coluna}::TEXT <> ALL(%s) "
                    "GROUP BY 1 ORDER BY 2 DESC LIMIT 1",
                    (r.inicio, r.fim, marcadas)).fetchone()
                if linha and linha[1] >= r.propostas:
                    r.entidade = linha[0]
            if r.entidade and r.tipo == "cpf":
                linha = conn.execute("SELECT cpf FROM core.cliente WHERE cliente_id = %s",
                                     (int(r.entidade),)).fetchone()
                r.cpf_mascarado = mascarar_cpf(linha[0]) if linha else None


def dias_ao_vivo(dsn: str, cfg: Mapping[str, Any]) -> list[date]:
    import psycopg

    from simulator.configuracao import fim_do_historico

    with psycopg.connect(dsn, autocommit=True) as conn:
        return [d for (d,) in conn.execute(
            "SELECT data_referencia FROM core.calendario_operacional WHERE data_referencia > %s "
            "ORDER BY 1", (fim_do_historico(cfg),))]


def ler_alertas(dsn: str) -> list[Alerta]:
    import psycopg

    consulta = ("SELECT alerta_id::TEXT, tipo, entidade_tipo, entidade_id, janela_inicio, "
                "janela_fim FROM serving.alerta WHERE tipo IN ('VELOCITY_CHECK', 'CONCENTRACAO')")
    with psycopg.connect(dsn, autocommit=True) as conn:
        linhas = conn.execute(consulta).fetchall()
    return [Alerta(*linha) for linha in linhas]


def separar_retrato(alertas: list[Alerta], fim_historico: date) -> tuple[list[Alerta], int]:
    limite = datetime.combine(fim_historico + timedelta(days=1), datetime.min.time(), UTC)
    ao_vivo = [a for a in alertas if a.janela_fim is None or _utc(a.janela_fim) >= limite]
    return ao_vivo, len(alertas) - len(ao_vivo)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m flink.alertas")
    parser.add_argument("--desde", type=date.fromisoformat)
    parser.add_argument("--ate", type=date.fromisoformat)
    parser.add_argument("--marcadas", type=Path, nargs="*", default=[],
                        help="saídas de `make rajada-marcada`")
    parser.add_argument("--saida", type=Path, default=EVIDENCIA)
    args = parser.parse_args(argv)
    from db.conexao import PreCondicao, dsn_admin_serving, dsn_debezium
    from simulator.configuracao import carregar, fim_do_historico

    try:
        cfg = carregar()
        oltp = dsn_debezium()
        dias = [d for d in dias_ao_vivo(oltp, cfg)
                if (args.desde is None or d >= args.desde) and (args.ate is None or d <= args.ate)]
        agenda = agenda_rajadas(cfg, dias) + ler_marcadas(args.marcadas)
        entidades_das_rajadas(oltp, agenda)
        alertas, no_retrato = separar_retrato(ler_alertas(dsn_admin_serving()),
                                              fim_do_historico(cfg))
    except (PreCondicao, ValueError) as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    dados = relatorio(agenda, alertas, dias, periodo_concentracao(cfg), no_retrato)
    texto = json.dumps(dados, indent=2, ensure_ascii=False, default=str)
    args.saida.parent.mkdir(parents=True, exist_ok=True)
    args.saida.write_text(texto + "\n", encoding="utf-8")
    print(texto)
    log.info("alertas_conferidos", ok=dados["ok"], rajadas=len(agenda),
             falsos_por_hora=dados["falsos_por_hora_simulada"])
    return 0 if dados["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
