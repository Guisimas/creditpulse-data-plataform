"""CPF sintético válido (FR-029): dígitos verificadores corretos, sem sequência repetida.

O número-base vem de uma bijeção de (dia, índice do cliente novo no dia) em 0..10⁹-1, deslocada
pela semente. Dias e índices distintos dão bases distintas, então o CPF é único em toda a carga
(histórico e ao vivo) sem consultar o banco, e o mesmo cliente recebe o mesmo CPF numa retomada.
"""

from __future__ import annotations

import hashlib
from datetime import date

MODULO = 10**9
MULTIPLICADOR = 3**18  # coprimo com 10⁹: a multiplicação é uma permutação de 0..10⁹-1
MAX_POR_DIA = 10_000


def digitos_verificadores(base: str) -> str:
    numeros = [int(d) for d in base]
    for tamanho in (9, 10):
        soma = sum(d * (tamanho + 1 - i) for i, d in enumerate(numeros[:tamanho]))
        numeros.append(soma * 10 % 11 % 10)
    return "".join(map(str, numeros[9:]))


def valido(cpf: str) -> bool:
    if len(cpf) != 11 or not cpf.isdigit() or len(set(cpf)) == 1:
        return False
    return digitos_verificadores(cpf[:9]) == cpf[9:]


def gerar(semente: int, dia: date, indice: int) -> str:
    if not 0 <= indice < MAX_POR_DIA:
        raise ValueError(f"no máximo {MAX_POR_DIA} clientes novos por dia")
    deslocamento = int.from_bytes(hashlib.sha256(f"cpf|{semente}".encode()).digest()[:8], "big")
    numero = dia.toordinal() % 100_000 * MAX_POR_DIA + indice
    base = f"{(numero * MULTIPLICADOR + deslocamento) % MODULO:09d}"
    if len(set(base)) == 1:  # 10 bases em 10⁹; troca o último dígito
        base = base[:8] + str((int(base[8]) + 1) % 10)
    return base + digitos_verificadores(base)
