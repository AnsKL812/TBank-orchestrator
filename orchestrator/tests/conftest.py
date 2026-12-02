import os
import sys

_here = os.path.dirname(os.path.abspath(__file__))
# Пакет app лежит в orchestrator/, общие подделки (fakes.py) — рядом с тестами
sys.path.insert(0, os.path.join(_here, ".."))
sys.path.insert(0, _here)
