"""Configuração comum da suíte.

- Fixtures de banco compartilhadas por `db/tests` e `simulator/tests`. O pytest só aceita
  `pytest_plugins` no conftest da raiz.
- Marcador `integracao`: vai para todo teste que sobe contêiner, direta ou indiretamente. O CI
  divide a suíte por ele, e `infra/tests/test_ci.py` confere que nenhum teste fica de fora.
"""

import pytest

pytest_plugins = ["db.tests.fixtures"]

# Fixtures que sobem contêiner. Quem depende de uma delas também recebe o marcador, porque
# `fixturenames` traz a cadeia inteira.
FIXTURES_COM_CONTEINER = frozenset({
    "postgres_servidor",     # db/tests/fixtures.py
    "pilha",                 # connect/tests/conftest.py
    "pilha_flink",           # flink/tests/conftest.py
    "registro_descartavel",  # contracts/tests/test_checar.py
    "redpanda",              # alert_relay/tests/test_integracao_alertas.py
    "pilha_observabilidade",  # observability/monitor/tests/test_pilha.py
    "promtool",
})


@pytest.hookimpl(tryfirst=True)  # antes da seleção por `-m`
def pytest_collection_modifyitems(items):
    for item in items:
        if FIXTURES_COM_CONTEINER.intersection(getattr(item, "fixturenames", ())):
            item.add_marker(pytest.mark.integracao)
