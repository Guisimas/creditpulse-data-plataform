"""Leitura, validação e hash da configuração do simulador.

Precedência: opção de linha de comando > variável de ambiente (`SIM_SEMENTE`, `SIM_RITMO`,
`SIM_MAX_MINUTOS`) > arquivo `--config` > `config/padrao.toml`. O `hash_config` ignora
`[ao_vivo]`, que não precisa ser determinístico.
"""

from __future__ import annotations

import copy
import hashlib
import json
import tomllib
from collections.abc import Mapping
from datetime import date, timedelta
from pathlib import Path
from typing import Any

PADRAO = Path(__file__).resolve().parent / "config" / "padrao.toml"
MODALIDADES = ("consignado", "pessoal", "cartao")
REGIOES = ("N", "NE", "CO", "SE", "S")
UFS = (
    "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG", "PA",
    "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO",
)


class ConfigInvalida(ValueError):
    def __init__(self, campo: str, motivo: str) -> None:
        super().__init__(f"{campo}: {motivo}")
        self.campo = campo


def _mesclar(base: dict[str, Any], extra: Mapping[str, Any]) -> dict[str, Any]:
    resultado = copy.deepcopy(base)
    for chave, valor in extra.items():
        if isinstance(valor, Mapping) and isinstance(resultado.get(chave), dict):
            resultado[chave] = _mesclar(resultado[chave], valor)
        else:
            resultado[chave] = copy.deepcopy(valor)
    return resultado


def carregar(
    caminho: Path | None = None,
    ambiente: Mapping[str, str] | None = None,
    opcoes: Mapping[str, Any] | None = None,
    hoje_real: date | None = None,
) -> dict[str, Any]:
    """Configuração final, já validada."""
    with PADRAO.open("rb") as arquivo:
        dados = tomllib.load(arquivo)
    if caminho:
        with Path(caminho).open("rb") as arquivo:
            dados = _mesclar(dados, tomllib.load(arquivo))
    ambiente = ambiente or {}
    if ambiente.get("SIM_SEMENTE"):
        dados["semente"] = int(ambiente["SIM_SEMENTE"])
    if ambiente.get("SIM_RITMO"):
        dados["ao_vivo"]["ritmo_originacao"] = float(ambiente["SIM_RITMO"])
    if ambiente.get("SIM_MAX_MINUTOS"):
        dados["ao_vivo"]["max_minutos"] = float(ambiente["SIM_MAX_MINUTOS"])
    for chave, valor in (opcoes or {}).items():
        if valor is None:
            continue
        if chave == "semente":
            dados["semente"] = int(valor)
        else:
            dados["ao_vivo"][chave] = valor
    validar(dados, hoje_real or date.today())
    return dados


def _faixa(dados: Mapping[str, Any], campo: str, minimo: float, maximo: float) -> None:
    valor = dados
    for parte in campo.split("."):
        valor = valor[parte]
    if not isinstance(valor, int | float) or not minimo <= valor <= maximo:
        raise ConfigInvalida(campo, f"precisa estar entre {minimo} e {maximo} (recebido {valor})")


def fim_do_historico(dados: Mapping[str, Any]) -> date:
    h = dados["historico"]
    return h["data_inicio"] + timedelta(days=h["dias"] - 1)


def validar(dados: Mapping[str, Any], hoje_real: date) -> None:
    if not isinstance(dados.get("semente"), int) or dados["semente"] < 0:
        raise ConfigInvalida("semente", "precisa ser um inteiro >= 0")
    h = dados["historico"]
    if not isinstance(h.get("data_inicio"), date):
        raise ConfigInvalida("historico.data_inicio", "precisa ser uma data (AAAA-MM-DD)")
    _faixa(dados, "historico.dias", 1, 730)
    _faixa(dados, "historico.clientes", 1, 10_000_000)
    _faixa(dados, "historico.contratos_alvo", 1, 10_000_000)
    _faixa(dados, "historico.taxa_aprovacao", 0.01, 1)

    fim = fim_do_historico(dados)
    # A idade é conferida pelo banco na data real de cadastro.
    if not fim - timedelta(days=365) <= hoje_real <= fim + timedelta(days=730):
        raise ConfigInvalida(
            "historico.data_inicio",
            f"a data real ({hoje_real}) precisa estar entre 1 ano antes e 2 anos depois do fim "
            f"do histórico ({fim}); mova data_inicio",
        )

    produtos = dados["produtos"]
    if set(produtos) != set(MODALIDADES):
        raise ConfigInvalida("produtos", f"precisa ter exatamente {', '.join(MODALIDADES)}")
    for modalidade, p in produtos.items():
        prefixo = f"produtos.{modalidade}"
        if not 0 < p["peso"] <= 1:
            raise ConfigInvalida(f"{prefixo}.peso", "precisa estar em (0, 1]")
        for campo in ("prazo_meses", "taxa_mensal", "valor"):
            minimo, maximo = p[campo]
            if not 0 < minimo <= maximo:
                raise ConfigInvalida(f"{prefixo}.{campo}", "faixa [mín, máx] com 0 < mín <= máx")

    a = dados["atraso"]
    for modalidade in MODALIDADES:
        if not 0 < a["base"][modalidade] < 1:
            raise ConfigInvalida(f"atraso.base.{modalidade}", "precisa estar em (0, 1)")
    if not a["base"]["cartao"] > a["base"]["pessoal"] > a["base"]["consignado"]:
        raise ConfigInvalida("atraso.base", "precisa seguir cartao > pessoal > consignado")
    if set(a["fator_regiao"]) != set(REGIOES):
        raise ConfigInvalida("atraso.fator_regiao", f"precisa ter {', '.join(REGIOES)}")
    try:
        ano, mes = (int(x) for x in a["safra_piorada"].split("-"))
        safra = date(ano, mes, 1)
    except (ValueError, AttributeError) as erro:
        raise ConfigInvalida("atraso.safra_piorada", "formato AAAA-MM") from erro
    if not h["data_inicio"].replace(day=1) <= safra or _somar_meses(safra, 6) > fim:
        raise ConfigInvalida(
            "atraso.safra_piorada", "precisa estar no histórico com pelo menos 6 meses de vida"
        )
    _faixa(dados, "atraso.fator_safra_piorada", 1, 100)
    _faixa(dados, "atraso.dias_baixa_prejuizo", 1, 3650)
    _faixa(dados, "atraso.fracao_paga_com_atraso", 0, 1)
    _faixa(dados, "atraso.atraso_maximo_dias", 1, 179)

    r = dados["rajadas"]
    if r["propostas"][0] < 5 or r["propostas"][0] > r["propostas"][1]:
        raise ConfigInvalida("rajadas.propostas", "mínimo >= 5 e mínimo <= máximo")
    _faixa(dados, "rajadas.janela_minutos_simulados", 1, 10)
    _faixa(dados, "rajadas.por_mes", 0, 1000)
    if not set(r["tipos"]) <= {"cpf", "dispositivo"} or not r["tipos"]:
        raise ConfigInvalida("rajadas.tipos", "use cpf e/ou dispositivo")

    c = dados["concentracao"]
    if c["modalidade"] not in MODALIDADES:
        raise ConfigInvalida("concentracao.modalidade", "modalidade desconhecida")
    if c["uf"] not in UFS:
        raise ConfigInvalida("concentracao.uf", "UF desconhecida")
    if c["inicio"] > c["fim"]:
        raise ConfigInvalida("concentracao.inicio", "precisa ser <= fim")
    _faixa(dados, "concentracao.multiplicador", 1, 100)

    cv = dados.get("concentracao_ao_vivo")
    if cv is not None:
        if cv["modalidade"] not in MODALIDADES:
            raise ConfigInvalida("concentracao_ao_vivo.modalidade", "modalidade desconhecida")
        if cv["uf"] not in UFS:
            raise ConfigInvalida("concentracao_ao_vivo.uf", "UF desconhecida")
        _faixa(dados, "concentracao_ao_vivo.inicio_dia", 1, 100_000)
        _faixa(dados, "concentracao_ao_vivo.fim_dia", 1, 100_000)
        if cv["inicio_dia"] > cv["fim_dia"]:
            raise ConfigInvalida("concentracao_ao_vivo.inicio_dia", "precisa ser <= fim_dia")
        _faixa(dados, "concentracao_ao_vivo.multiplicador", 1, 100)

    _faixa(dados, "ao_vivo.ritmo_originacao", 5, 50)
    _faixa(dados, "ao_vivo.segundos_por_dia", 1, 86_400)
    _faixa(dados, "ao_vivo.max_minutos", 1, 100_000)


def validar_produtos(dados: Mapping[str, Any], linhas: list[tuple]) -> None:
    """Confere taxas e prazos contra `core.produto` (modalidade, taxa_min, taxa_max, prazo_max)."""
    no_banco = {modalidade: (tmin, tmax, prazo) for modalidade, tmin, tmax, prazo in linhas}
    for modalidade, p in dados["produtos"].items():
        if modalidade not in no_banco:
            raise ConfigInvalida(f"produtos.{modalidade}", "não existe em core.produto")
        tmin, tmax, prazo_max = no_banco[modalidade]
        if not float(tmin) <= p["taxa_mensal"][0] <= p["taxa_mensal"][1] <= float(tmax):
            raise ConfigInvalida(f"produtos.{modalidade}.taxa_mensal", "fora da faixa do produto")
        if p["prazo_meses"][1] > prazo_max:
            raise ConfigInvalida(f"produtos.{modalidade}.prazo_meses", "acima do prazo do produto")


def hash_config(dados: Mapping[str, Any]) -> str:
    # Só o que muda o histórico: a sessão ao vivo e a concentração ao vivo ficam de fora.
    sem_ao_vivo = {k: v for k, v in dados.items()
                   if k not in ("ao_vivo", "semente", "concentracao_ao_vivo")}
    normalizado = json.dumps(sem_ao_vivo, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(normalizado.encode("utf-8")).hexdigest()


def _somar_meses(dia: date, meses: int) -> date:
    total = dia.month - 1 + meses
    return date(dia.year + total // 12, total % 12 + 1, min(dia.day, 28))


somar_meses = _somar_meses
