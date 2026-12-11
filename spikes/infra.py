"""Criação, janelas de acesso e remoção da infraestrutura da fase (FR-007, FR-009, FR-012, FR-013).

Uso: `python -m spikes.infra up | acesso-amplo-on --motivo M | acesso-amplo-off | down-banco | down`
"""

from __future__ import annotations

import argparse
import sys

from spikes import janelas, recursos, registro
from spikes.config import P3, TF_DIR, gravar_json, ler_env, ler_json
from spikes.ferramentas import (
    FalhaDeFerramenta,
    recursos_no_state,
    saidas,
    terraform,
    variaveis_terraform,
)
from spikes.log import Log

ESTADO = TF_DIR / "terraform.auto.tfvars.json"
log = Log()


def _estado() -> dict[str, bool]:
    return ler_json(ESTADO, {"acesso_amplo_temporario": False, "criar_banco": True})


def _gravar_estado(**valores: bool) -> None:
    gravar_json(ESTADO, {**_estado(), **valores})


def _aplicar(env: dict[str, str]) -> None:
    terraform("init", "-input=false")
    terraform("apply", "-input=false", "-auto-approve", env=env)
    saidas.cache_clear()
    regiao = None
    try:
        regiao = saidas().get("regiao")
    except FalhaDeFerramenta:
        pass
    recursos.sincronizar(recursos_no_state(), regiao)


def up() -> int:
    if not registro.caminho(P3).exists():
        log.erro("rode a conferência da gratuidade antes (make spike-p3), FR-004")
        return 2
    env = variaveis_terraform()
    _gravar_estado(acesso_amplo_temporario=False)
    if registro.carregar(P3)["veredito"] == "reprovado":
        log.aviso(
            "gratuidade reprovada: o servidor de banco será pago; rode "
            "`make spike-infra-down-banco` logo depois da V3 e da V4 "
            "(máximo de 8 horas de servidor, FR-007)"
        )
    try:
        _aplicar(env)
    except FalhaDeFerramenta as erro:
        recursos.registrar_evento("falha_criacao", str(erro))
        log.erro(
            "a criação falhou no meio: rode `make spike-infra-down` antes de tentar de novo "
            "(falha registrada para o ADR)",
            detalhe=str(erro),
        )
        return 1
    log.info("infraestrutura criada só com a regra do IP local")
    return 0


def acesso_amplo(ligar: bool, motivo: str | None) -> int:
    env = variaveis_terraform()
    if ligar:
        if not _estado().get("criar_banco", True):
            log.erro("o servidor de banco foi removido; não há o que liberar")
            return 2
        try:
            janelas.abrir(motivo or "")
        except janelas.JanelaInvalida as erro:
            log.erro(str(erro))
            return 2
        _gravar_estado(acesso_amplo_temporario=True)
        try:
            _aplicar(env)
        except FalhaDeFerramenta as erro:
            log.erro("falha ao abrir a regra ampla; fechando a janela", detalhe=str(erro))
            _gravar_estado(acesso_amplo_temporario=False)
            _aplicar(env)
            janelas.fechar()
            return 1
        log.info(
            "regra ampla ligada: rode `make spike-acesso-amplo-off` em até 60 minutos",
            motivo=motivo,
        )
        return 0
    _gravar_estado(acesso_amplo_temporario=False)
    _aplicar(env)
    try:
        janela = janelas.fechar()
    except janelas.JanelaInvalida as erro:
        log.aviso(str(erro))
        return 0
    if janela["violacao"]:
        log.erro("a janela passou de 60 minutos: violação registrada (SC-010)", **janela)
        return 1
    log.info("regra ampla desligada", **janela)
    return 0


def down_banco() -> int:
    from spikes import limpar_credenciais

    limpar_credenciais.remover_slot_e_excecao()
    env = variaveis_terraform()
    _gravar_estado(criar_banco=False, acesso_amplo_temporario=False)
    _aplicar(env)
    vida = recursos.vida_do_servidor()
    horas = round(vida.total_seconds() / 3600, 2)
    if vida > recursos.VIDA_MAXIMA_SERVIDOR:
        log.erro("o servidor passou de 8 horas de vida somadas (FR-007)", horas=horas)
        return 1
    log.info("servidor de banco removido; storage e identidade mantidos", horas_de_servidor=horas)
    return 0


def down() -> int:
    from spikes import limpar_credenciais

    env_local = ler_env()
    env = variaveis_terraform(env_local)
    limpar_credenciais.limpar(incluir_env=False)
    try:
        terraform("init", "-input=false")
        terraform("destroy", "-input=false", "-auto-approve", env=env)
    except FalhaDeFerramenta as erro:
        recursos.registrar_evento("falha_remocao", str(erro))
        log.erro(
            "a remoção falhou: a fase não termina até ela concluir (motivo vai no ADR)",
            detalhe=str(erro),
        )
        return 1
    recursos.sincronizar([])
    # O state guarda senhas: só é apagado depois de um destroy bem-sucedido (FR-013).
    for arquivo in [*TF_DIR.glob("terraform.tfstate*"), ESTADO]:
        arquivo.unlink(missing_ok=True)
    limpar_credenciais.limpar_env()
    log.info("infraestrutura removida e state local apagado; rode `make spike-infra-check`")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="acao", required=True)
    sub.add_parser("up")
    sub.add_parser("acesso-amplo-on").add_argument(
        "--motivo", choices=janelas.MOTIVOS, required=True
    )
    sub.add_parser("acesso-amplo-off")
    sub.add_parser("down-banco")
    sub.add_parser("down")
    args = parser.parse_args(argv)
    try:
        if args.acao == "up":
            return up()
        if args.acao == "acesso-amplo-on":
            return acesso_amplo(True, args.motivo)
        if args.acao == "acesso-amplo-off":
            return acesso_amplo(False, None)
        if args.acao == "down-banco":
            return down_banco()
        return down()
    except FalhaDeFerramenta as erro:
        log.erro(str(erro))
        return 2


if __name__ == "__main__":
    sys.exit(main())
