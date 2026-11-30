"""app.py

Punto de entrada de la interfaz analítica de apoyo a decisiones logísticas
para Ransa Comercial S.A. (Streamlit).
Redirige a la implementación corporativa completa en src/interface/app.py.
"""

import sys
import os

_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from src.interface.app import main

if __name__ == "__main__":
    main()
