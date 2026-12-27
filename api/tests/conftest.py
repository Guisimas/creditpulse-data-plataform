"""No Windows, o `psycopg` assíncrono não roda no laço padrão (Proactor): os testes usam o laço
de seletores, como o `uvicorn` faz no Linux do contêiner."""

import asyncio
import sys

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
