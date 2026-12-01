"""
Ejecuta el notebook de Colab (colab/entrenar_model2vec.ipynb) fuera de Colab, en CPU, con un modelo
base sintético (sin descargas) y verifica que los .pkl resultantes funcionen como los usa la app.

Requiere `model2vec[train]` (torch); si no está instalado, la prueba se omite.
"""
import json
import os
import random
import re
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("torch")
pytest.importorskip("model2vec.train")

RAIZ = Path(__file__).resolve().parent.parent
NOTEBOOK = RAIZ / "colab" / "entrenar_model2vec.ipynb"

TEMAS = {
    "Conflicto, orden público y seguridad": ["bloqueo", "tropel", "encapuchados", "protesta", "disturbios"],
    "Acreditación y calidad educativa": ["ranking", "acreditación", "QS", "calidad", "escalafón"],
    "Salud pública y ciencias de la salud": ["hospital", "vacuna", "pacientes", "dengue", "medicina"],
}
TONO = {"Conflicto, orden público y seguridad": "negativo ", "Acreditación y calidad educativa": "Positivo",
        "Salud pública y ciencias de la salud": "NEUTRO"}
RELLENO = ("la universidad nacional de colombia informó que en bogotá durante la semana se presentó "
           "una situación con estudiantes y profesores").split()


def _datos(n=360):
    r = random.Random(0)
    filas = []
    for i in range(n):
        tema = r.choice(list(TEMAS))
        txt = " ".join(r.choice(RELLENO) for _ in range(20)) + " " + " ".join(r.choice(TEMAS[tema]) for _ in range(4))
        filas.append({"Título": f"Noticia {i} sobre {r.choice(TEMAS[tema])}", "Resumen - Aclaracion": txt,
                      "Tono": TONO[tema], "Tema IA": tema.upper() if i % 5 == 0 else tema})
    filas.append({"Título": "x", "Resumen - Aclaracion": "y", "Tono": "-", "Tema IA": "Sin clasificar"})
    return filas


def _base_sintetica(destino, textos):
    import numpy as np
    from model2vec import StaticModel
    from tokenizers import Tokenizer, models, normalizers, pre_tokenizers, trainers
    tok = Tokenizer(models.WordPiece(unk_token="[UNK]"))
    tok.normalizer = normalizers.BertNormalizer(lowercase=True, strip_accents=True)
    tok.pre_tokenizer = pre_tokenizers.BertPreTokenizer()
    tok.train_from_iterator(textos, trainers.WordPieceTrainer(vocab_size=2000, special_tokens=["[UNK]", "[PAD]"]))
    vec = np.random.default_rng(0).normal(size=(tok.get_vocab_size(), 32)).astype(np.float32)
    StaticModel(vectors=vec, tokenizer=tok, normalize=True).save_pretrained(destino)


RUNNER = r'''
import json, re, sys
nb = json.load(open(sys.argv[1]))
params = json.loads(sys.argv[2])
def display(o, *a, **k):
    o = getattr(o, "data", o) if type(o).__name__ == "Styler" else o
    print(o.to_string()[:300] if hasattr(o, "to_string") else o)
ns = {"ARCHIVO_XLSX": "noticias.xlsx", "display": display}
for c in nb["cells"]:
    if c["cell_type"] != "code":
        continue
    src = "\n".join(l for l in "".join(c["source"]).splitlines() if not l.strip().startswith(("!", "%")))
    for k, v in params.items():
        src = re.sub(rf"^{k} = .*$", f"{k} = {v!r}", src, flags=re.M)
    exec(compile(src, "celda", "exec"), ns)
print("RESULTADO", json.dumps({k: {"MB": v["MB"], "exactitud": v["exactitud_prueba"]} for k, v in ns["INFORME"].items()}))
'''


@pytest.mark.parametrize("poda,precision", [("latino", "float16"), ("datos", "int8")])
def test_notebook_genera_pkl_compatibles_con_la_app(tmp_path, poda, precision):
    import pandas as pd
    filas = _datos()
    pd.DataFrame(filas).to_excel(tmp_path / "noticias.xlsx", index=False)
    _base_sintetica(str(tmp_path / "base"), [f["Título"] + " " + f["Resumen - Aclaracion"] for f in filas])
    (tmp_path / "runner.py").write_text(RUNNER)
    params = {"PERMITIR_CPU": True, "MODELO_BASE": "base", "BUSQUEDA": "rápida",
              "PODA_VOCABULARIO": poda, "GUARDAR_EN": precision}
    r = subprocess.run([sys.executable, "runner.py", str(NOTEBOOK), json.dumps(params)], cwd=tmp_path,
                       capture_output=True, text=True, timeout=900)
    assert r.returncode == 0, r.stderr[-3000:]
    resultado = json.loads(re.search(r"RESULTADO (.*)", r.stdout).group(1))
    assert set(resultado) == {"tema", "tono"}
    assert all(v["exactitud"] > 0.8 for v in resultado.values())

    # La app carga los .pkl SIN torch y con el mismo texto de entrada (texto_para_embedding)
    verificacion = f'''
import sys; sys.modules["torch"] = None
sys.path.insert(0, {str(RAIZ)!r})
import joblib
from textos import texto_para_embedding
x = [texto_para_embedding("Estudiantes bloquean", "bloqueo tropel encapuchados protesta disturbios")]
tono = joblib.load("modelos/modelo_tono.pkl").predict(x)
tema = joblib.load("modelos/modelo_tema.pkl").predict(x)
print(tono[0], "|", tema[0])
'''
    r = subprocess.run([sys.executable, "-c", verificacion], cwd=tmp_path, capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    tono, tema = [s.strip() for s in r.stdout.strip().splitlines()[-1].split("|")]
    assert tono == "Negativo"
    assert tema == "Conflicto, orden público y seguridad"
