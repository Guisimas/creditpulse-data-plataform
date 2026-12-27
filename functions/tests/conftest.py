"""O runtime da Function importa os módulos pela raiz do pacote (`functions/alertas/`).

Os testes fazem o mesmo, para que `import envio` funcione aqui e na nuvem.
"""

import sys
from pathlib import Path

PACOTE = Path(__file__).resolve().parents[1] / "alertas"
if str(PACOTE) not in sys.path:
    sys.path.insert(0, str(PACOTE))
