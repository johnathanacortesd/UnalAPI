"""
Ejecuta el notebook de Colab (colab/entrenar_tono_tema.ipynb) fuera de Colab, en CPU, con un modelo
base sintético (sin descargas), y verifica que los .pkl se usen exactamente como en cada app:
  * UnalAPI:                 joblib.load(...).predict(texto_para_embedding(título, resumen)), sin torch
  * limpieza-nissan_chery:   tono.predict(título + " " + resumen); tema.predict(texto sin stopwords),
                             decision_function / predict_proba y classes_ (segunda opción de tema)

Requiere `model2vec[train]` (torch) y nltk con stopwords; si faltan, la prueba se omite.
"""
import json
import random
import re
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("torch")
pytest.importorskip("model2vec.train")
nltk = pytest.importorskip("nltk")
try:
    nltk.data.find("corpora/stopwords")
except LookupError:
    pytest.skip("faltan las stopwords de NLTK", allow_module_level=True)

RAIZ = Path(__file__).resolve().parent.parent
NOTEBOOK = RAIZ / "colab" / "entrenar_tono_tema.ipynb"

TEMAS_UNAL = {
    "Conflicto, orden público y seguridad": ["bloqueo", "tropel", "encapuchados", "protesta", "disturbios"],
    "Acreditación y calidad educativa": ["ranking", "acreditación", "QS", "calidad", "escalafón"],
    "Salud pública y ciencias de la salud": ["hospital", "vacuna", "pacientes", "dengue", "medicina"],
}
TEMAS_NISSAN = {
    "Recall - Fallas técnicas": ["recall", "falla", "revisión", "airbag", "defecto"],
    "Lanzamientos": ["lanzamiento", "nuevo", "versión", "presentó", "modelo"],
    "Electrificación": ["eléctrico", "batería", "carga", "híbrido", "autonomía"],
}
TONO = {0: "negativo ", 1: "Positivo", 2: "NEUTRO"}
RELLENO = ("la marca informó que en bogotá durante la semana se presentó una situación con clientes "
           "y concesionarios de colombia").split()


def _datos(temas, n=360):
    r = random.Random(0)
    filas = []
    for i in range(n):
        j = r.randrange(len(temas))
        tema = list(temas)[j]
        txt = " ".join(r.choice(RELLENO) for _ in range(20)) + " " + " ".join(r.choice(temas[tema]) for _ in range(4))
        filas.append({"Título": f"Noticia {i} sobre {r.choice(temas[tema])}", "Resumen - Aclaracion": txt,
                      "Tono": TONO[j], "Tema IA": tema.upper() if i % 5 == 0 else tema,
                      "Temas Generales - Tema": tema, "Tema": "Indefinido"})
    filas.append({"Título": "x", "Resumen - Aclaracion": "y", "Tono": "-", "Tema IA": "Sin clasificar",
                  "Temas Generales - Tema": "-", "Tema": "-"})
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
print("RESULTADO", json.dumps({k: {"modelo": v["modelo"], "exactitud": v["exactitud_prueba"], "archivo": v["archivo"]}
                               for k, v in ns["INFORME"].items()}))
'''

BLOQUEADOR = '''
class _SinPaquete:   # simula que el paquete NO está instalado (como en Streamlit Cloud)
    def __init__(self, *nombres): self.nombres = set(nombres)
    def find_spec(self, nombre, path=None, target=None):
        if nombre.split(".")[0] in self.nombres:
            raise ImportError(f"{nombre} no instalado")
'''

VERIFICAR_UNAL = BLOQUEADOR.replace("{", "{{").replace("}", "}}") + '''
import sys; sys.meta_path.insert(0, _SinPaquete("torch"))
sys.path.insert(0, {raiz!r})
import joblib
from textos import texto_para_embedding
x = [texto_para_embedding("Estudiantes bloquean", "bloqueo tropel encapuchados protesta disturbios")]
print(joblib.load("modelos/modelo_tono.pkl").predict(x)[0], "|", joblib.load("modelos/modelo_tema.pkl").predict(x)[0])
'''

# Réplica de classify_with_pkl / segunda_opcion_tema de limpieza-nissan_chery/app.py
VERIFICAR_NISSAN = BLOQUEADOR.replace("{", "{{").replace("}", "}}") + '''
import sys, re
sys.meta_path.insert(0, _SinPaquete("torch", {bloquear}))
import joblib, numpy as np, pandas as pd
from nltk.corpus import stopwords
stop = set(stopwords.words("spanish"))
def preprocess_text_for_topic(text):
    return " ".join(t for t in re.findall(r"\\b\\w+\\b", text.lower()) if t not in stop)
LABEL_MAP_TONO = {{1: "Positivo", 0: "Neutro", -1: "Negativo", "1": "Positivo", "0": "Neutro", "-1": "Negativo"}}
sentiment_pipeline = joblib.load("pipeline_sentimiento.pkl")
topic_pipeline = joblib.load("pipeline_tema.pkl")
df = pd.DataFrame({{"Título": ["Llamado a revisión"], "Resumen - Aclaracion": ["recall falla airbag defecto revisión"]}}, index=[7])
texto_ia = df["Título"].fillna("") + " " + df["Resumen - Aclaracion"].fillna("")
tono = [LABEL_MAP_TONO.get(p, str(p).title()) for p in sentiment_pipeline.predict(texto_ia)]
proc = texto_ia.apply(preprocess_text_for_topic)
tema = topic_pipeline.predict(proc)
puntajes = np.asarray(topic_pipeline.decision_function(proc) if hasattr(topic_pipeline, "decision_function")
                      else topic_pipeline.predict_proba(proc))
assert puntajes.shape == (1, len(topic_pipeline.classes_))
print(tono[0], "|", tema[0])
'''


@pytest.mark.parametrize("destino,motor,poda,precision", [
    ("UnalAPI", "automático (el más preciso)", "latino", "float16"),
    ("limpieza-nissan_chery", "solo Model2Vec", "datos", "int8"),
    ("limpieza-nissan_chery", "solo scikit-learn", "latino", "float16"),
])
def test_notebook_genera_pkl_compatibles(tmp_path, destino, motor, poda, precision):
    import pandas as pd
    temas = TEMAS_UNAL if destino == "UnalAPI" else TEMAS_NISSAN
    filas = _datos(temas)
    pd.DataFrame(filas).to_excel(tmp_path / "noticias.xlsx", index=False)
    _base_sintetica(str(tmp_path / "base"), [f["Título"] + " " + f["Resumen - Aclaracion"] for f in filas])
    (tmp_path / "runner.py").write_text(RUNNER)
    params = {"PERMITIR_CPU": True, "MODELO_BASE": "base", "BUSQUEDA": "rápida", "APP_DESTINO": destino,
              "MOTOR": motor, "PODA_VOCABULARIO": poda, "GUARDAR_EN": precision}
    r = subprocess.run([sys.executable, "runner.py", str(NOTEBOOK), json.dumps(params)], cwd=tmp_path,
                       capture_output=True, text=True, timeout=1200)
    assert r.returncode == 0, r.stderr[-3000:]
    resultado = json.loads(re.search(r"RESULTADO (.*)", r.stdout).group(1))
    assert set(resultado) == {"tema", "tono"}
    assert all(v["exactitud"] > 0.8 for v in resultado.values())
    if motor == "solo Model2Vec":
        assert {v["modelo"] for v in resultado.values()} == {"Model2Vec"}
    if motor == "solo scikit-learn":
        assert {v["modelo"] for v in resultado.values()} == {"scikit-learn"}

    if destino == "UnalAPI":
        assert {v["archivo"] for v in resultado.values()} == {"modelos/modelo_tono.pkl", "modelos/modelo_tema.pkl"}
        script, esperado = VERIFICAR_UNAL.format(raiz=str(RAIZ)), ("Negativo", "Conflicto, orden público y seguridad")
    else:
        assert {v["archivo"] for v in resultado.values()} == {"pipeline_sentimiento.pkl", "pipeline_tema.pkl"}
        # con scikit-learn, la app de Nissan no necesita model2vec (su requirements.txt no lo tiene)
        bloquear = '"model2vec"' if motor == "solo scikit-learn" else ""
        script, esperado = VERIFICAR_NISSAN.format(bloquear=bloquear), ("Negativo", "Recall - Fallas técnicas")
    r = subprocess.run([sys.executable, "-c", script], cwd=tmp_path, capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    obtenido = tuple(s.strip() for s in r.stdout.strip().splitlines()[-1].split("|"))
    assert obtenido == esperado
