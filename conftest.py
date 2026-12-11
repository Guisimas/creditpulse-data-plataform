# Fixtures de banco compartilhadas por `db/tests` e `simulator/tests`. O pytest só aceita
# `pytest_plugins` no conftest da raiz.
pytest_plugins = ["db.tests.fixtures"]
