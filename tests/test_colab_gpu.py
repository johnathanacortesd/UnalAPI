"""
Ejecuta colab/entrenar_gpu.py fuera de Colab (CPU, modelo base sintético) y verifica que los .pkl
se carguen y predigan como en UnalAPI, sin torch instalado.
"""
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("torch")
pytest.importorskip("model2vec.train")

from tests.test_colab_notebook import BLOQUEADOR, TEMAS_UNAL, _base_sintetica, _datos  # noqa: E402

RAIZ = Path(__file__).resolve().parent.parent
SCRIPT = RAIZ / "colab" / "entrenar_gpu.py"

VERIFICAR = BLOQUEADOR + '''
import sys; sys.meta_path.insert(0, _SinPaquete("torch"))
sys.path.insert(0, RAIZ)
import joblib
from textos import texto_para_embedding
x = [texto_para_embedding("", "bloqueo tropel encapuchados protesta disturbios")]
tono, tema = joblib.load("modelos/modelo_tono.pkl"), joblib.load("modelos/modelo_tema.pkl")
assert tema.metricas["campo"] == "tema"
print(tono.predict(x)[0], "|", tema.predict(x)[0])
'''


@pytest.mark.parametrize("forzar", [None, "Híbrido"])
def test_script_gpu_genera_pkl(tmp_path, forzar):
    import pandas as pd
    filas = _datos(TEMAS_UNAL)
    pd.DataFrame(filas).to_excel(tmp_path / "noticias.xlsx", index=False)
    _base_sintetica(str(tmp_path / "base"), [f["Resumen"] for f in filas])
    src = SCRIPT.read_text()
    src = src.replace('ARCHIVO_XLSX = ""', 'ARCHIVO_XLSX = "noticias.xlsx"')
    src = src.replace('MODELO_BASE = "minishlab/potion-multilingual-128M"', 'MODELO_BASE = "base"')
    src = src.replace('BUSQUEDA = "completa"', 'BUSQUEDA = "rápida"')
    if forzar:   # fuerza el ganador para probar la exportación del híbrido
        src = src.replace("GANADOR[campo] = max(", f"GANADOR[campo] = {forzar!r} or max(")
    src += "\nprint('RESULTADO', __import__('json').dumps({k: v['modelo'] for k, v in INFORME.items()}))\n"
    (tmp_path / "s.py").write_text(src)
    r = subprocess.run([sys.executable, "s.py"], cwd=tmp_path, capture_output=True, text=True, timeout=1500)
    assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-3000:]
    resultado = json.loads(re.search(r"RESULTADO (.*)", r.stdout).group(1))
    assert set(resultado) == {"tema", "tono"}
    if forzar:
        assert set(resultado.values()) == {forzar}
    r = subprocess.run([sys.executable, "-c", f"RAIZ = {str(RAIZ)!r}\n" + VERIFICAR], cwd=tmp_path,
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    obtenido = tuple(s.strip() for s in r.stdout.strip().splitlines()[-1].split("|"))
    assert obtenido == ("Negativo", "Conflicto, orden público y seguridad")
