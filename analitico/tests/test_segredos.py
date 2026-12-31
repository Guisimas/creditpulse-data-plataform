"""Secret scope do Databricks a partir do `.env` e do Key Vault, com clientes falsos."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from analitico import segredos

ENV = {
    "KEY_VAULT_URI": "https://kv.example/", "ADLS_CONTA": "stcpdl1",
    "ANALITICO_TENANT_ID": "tenant-1", "ANALITICO_CLIENTE_ID": "cliente-1",
    "PG_HOST": "psql.example", "PG_BANCO_SERVING": "serving",
}
COFRE = {"analitico-sp-segredo": "segredo-adls-XYZ", "pg-databricks-senha": "senha-pg-XYZ"}


class WorkspaceFalso:
    def __init__(self, escopos=(), responde=True) -> None:
        self.gravados: dict[tuple[str, str], str] = {}
        self.criados: list[str] = []
        self._escopos = list(escopos)
        self._responde = responde
        self.secrets = SimpleNamespace(
            list_scopes=lambda: [SimpleNamespace(name=n) for n in self._escopos],
            create_scope=lambda scope: self.criados.append(scope),
            put_secret=lambda scope, key, string_value: self.gravados.__setitem__(
                (scope, key), string_value),
        )
        self.current_user = SimpleNamespace(me=self._me)

    def _me(self):
        if not self._responde:
            raise ConnectionError("sem rede")
        return SimpleNamespace(user_name="operador")


def _ler(_uri, nome):
    return COFRE[nome]


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setattr(segredos, "ler_env", lambda: dict(ENV))


def test_grava_todas_as_chaves_sem_logar_segredo(env, capsys):
    cliente = WorkspaceFalso()
    assert segredos.main([], cliente=cliente, ler_segredo=_ler) == 0
    assert cliente.criados == ["creditpulse"]
    assert {k for _, k in cliente.gravados} == set(segredos.CHAVES)
    assert cliente.gravados[("creditpulse", "pg_usuario")] == "databricks_writer"
    assert cliente.gravados[("creditpulse", "adls_segredo")] == COFRE["analitico-sp-segredo"]
    assert cliente.gravados[("creditpulse", "pg_senha")] == COFRE["pg-databricks-senha"]
    saida = capsys.readouterr()
    for valor in COFRE.values():
        assert valor not in saida.out + saida.err


def test_scope_existente_nao_e_recriado(env):
    cliente = WorkspaceFalso(escopos=["creditpulse"])
    assert segredos.main([], cliente=cliente, ler_segredo=_ler) == 0
    assert cliente.criados == []


def test_workspace_que_nao_responde_e_pre_condicao(env):
    cliente = WorkspaceFalso(responde=False)
    assert segredos.main([], cliente=cliente, ler_segredo=_ler) == 2
    assert cliente.gravados == {}


def test_sem_make_env_e_pre_condicao(monkeypatch):
    monkeypatch.setattr(segredos, "ler_env", lambda: {"PG_HOST": "x"})
    cliente = WorkspaceFalso()
    assert segredos.main([], cliente=cliente, ler_segredo=_ler) == 2
    assert cliente.gravados == {}
