"""
Genera el notebook colab/entrenar_tono_tema.ipynb y el script colab/entrenar_tono_tema.py
(el mismo código, para pegarlo en una celda de Colab) a partir de las celdas definidas aquí.
Para cambiarlos, edita este archivo y ejecuta:
    python colab/construir_notebook.py colab/entrenar_tono_tema.ipynb colab/entrenar_tono_tema.py
"""
import json
import sys

celdas = []


def md(texto):
    celdas.append({"cell_type": "markdown", "metadata": {}, "source": texto.strip("\n").splitlines(True)})


def code(texto):
    celdas.append({"cell_type": "code", "metadata": {"cellView": "form"}, "execution_count": None,
                   "outputs": [], "source": texto.strip("\n").splitlines(True)})


md(r"""
# Entrenamiento de los .pkl de TONO y TEMA para apps de Streamlit

Entrena los clasificadores de **tono** y **tema** a partir de un Excel con noticias ya clasificadas
y genera los `.pkl` listos para copiar en el repositorio de la app.

Compite con dos familias de modelos y exporta la **más precisa** en noticias que el modelo no vio:

| Modelo | Qué es | En la app necesita |
|---|---|---|
| **Model2Vec** (`minishlab/potion-multilingual-128M`, ajustado en **GPU**) | Embeddings estáticos multilingües de 2025, ajustados con tus noticias: entiende sinónimos y contexto | `model2vec` (solo numpy, sin torch) |
| **TF-IDF + SVM/Regresión logística** (scikit-learn) | Palabras y fragmentos de palabras con pesos; muy rápido | solo `scikit-learn` (como hoy) |

Los `.pkl` salen con el **nombre** y el **formato de entrada** que espera cada app:

| App destino | Archivos | Texto que recibe el modelo |
|---|---|---|
| **UnalAPI** | `modelos/modelo_tono.pkl`, `modelos/modelo_tema.pkl` | `texto_para_embedding(título, resumen)` |
| **limpieza-nissan_chery** | `pipeline_sentimiento.pkl`, `pipeline_tema.pkl` (en la raíz) | tono: `título + " " + resumen`; tema: lo mismo sin stopwords (NLTK) |

**Pasos:** *Entorno de ejecución → Cambiar tipo de entorno → **GPU*** y luego *Entorno de ejecución →
**Ejecutar todo***. El paso 3 pide el `.xlsx` con columnas de **resumen**, **tono** y **tema** (el **título**
es opcional, pero mejora la precisión porque las apps también lo usan).
""")

code(r"""
#@title 1 · Instalación silenciosa y GPU
import subprocess, sys
_pip = subprocess.run([sys.executable, "-m", "pip", "install", "-q", "model2vec[train]==0.11.0", "openpyxl", "nltk"],
                      capture_output=True, text=True)
if _pip.returncode != 0:
    print(_pip.stdout[-3000:], _pip.stderr[-3000:])
    raise SystemExit("❌ Falló la instalación de dependencias")
print("✅ Dependencias instaladas")

import torch, sklearn
#@markdown Sin GPU el script sigue funcionando: scikit-learn no la necesita y Model2Vec entrena con los embeddings congelados (≈10× más rápido en CPU).
PERMITIR_CPU = True  #@param {type:"boolean"}

if torch.cuda.is_available():
    gpu = torch.cuda.get_device_properties(0)
    print(f"✅ GPU: {gpu.name} · {gpu.total_memory / 1024**3:.1f} GB · torch {torch.__version__} · scikit-learn {sklearn.__version__}")
    torch.backends.cuda.matmul.allow_tf32 = True
    torch.backends.cudnn.allow_tf32 = True
    torch.backends.cudnn.benchmark = True
    DISPOSITIVO = "cuda"
elif PERMITIR_CPU:
    print(f"⚠️ Sin GPU · scikit-learn {sklearn.__version__}. Model2Vec se entrenará en CPU con los embeddings congelados "
          "y 4 configuraciones por campo (para no tardar horas). Para la máxima precisión de Model2Vec, usa una GPU.")
    DISPOSITIVO = "cpu"
else:
    raise SystemExit("❌ No hay GPU. Entorno de ejecución → Cambiar tipo de entorno → GPU, y vuelve a ejecutar todo.")
""")

code(r"""
#@title 2 · Parámetros
APP_DESTINO = "UnalAPI"  #@param ["UnalAPI", "limpieza-nissan_chery"]
#@markdown **Modelo**: *automático* entrena ambos y exporta el más preciso; *solo scikit-learn* no añade dependencias a la app.
MOTOR = "automático (el más preciso)"  #@param ["automático (el más preciso)", "solo scikit-learn", "solo Model2Vec"]
#@markdown En *automático*, Model2Vec solo se elige si supera a scikit-learn por al menos este margen de F1 macro (puntos):
MARGEN_MODEL2VEC = 0.5  #@param {type:"number"}
#@markdown **Búsqueda de hiperparámetros**: *completa* = más configuraciones y más precisión; *rápida* = menos tiempo.
BUSQUEDA = "completa"  #@param ["completa", "rápida"]
MODELO_BASE = "minishlab/potion-multilingual-128M"  #@param ["minishlab/potion-multilingual-128M"] {allow-input: true}
#@markdown Tamaño de lote de Model2Vec en GPU: *auto* (mejor precisión) o un número fijo grande para exprimir la GPU.
LOTE = "auto"  #@param ["auto", "128", "256", "512", "1024", "2048"]
MAX_TOKENS = 2048  #@param {type:"integer"}
#@markdown Tope de epochs por configuración de Model2Vec (se detiene antes si la validación deja de mejorar 5 epochs seguidas):
MAX_EPOCAS = 30  #@param {type:"integer"}
#@markdown **Tamaño del .pkl de Model2Vec** (GitHub admite hasta 100 MB por archivo): *latino* quita alfabetos que no aparecen en español; *datos* deja solo las palabras de tu Excel.
PODA_VOCABULARIO = "latino"  #@param ["latino", "datos", "ninguna"]
GUARDAR_EN = "float16"  #@param ["float16", "int8", "float32"]
PORC_PRUEBA = 0.15  #@param {type:"slider", min:0.05, max:0.3, step:0.05}
MIN_EJEMPLOS_POR_CLASE = 5  #@param {type:"integer"}
#@markdown Solo UnalAPI: aceptar únicamente los 23 temas oficiales.
SOLO_TAXONOMIA_UNAL = True  #@param {type:"boolean"}
#@markdown Reentrenar el modelo final con entrenamiento + prueba (recomendado).
REENTRENAR_CON_TODO = True  #@param {type:"boolean"}
SEMILLA = 42  #@param {type:"integer"}
#@markdown ---
#@markdown Nombres de columnas del Excel (no importan mayúsculas ni tildes; si no existen, se detectan automáticamente):
COL_RESUMEN = "resumen"  #@param {type:"string"}
COL_TONO = "tono"  #@param {type:"string"}
COL_TEMA = "tema"  #@param {type:"string"}
#@markdown Título opcional (vacío = no se usa):
COL_TITULO = ""  #@param {type:"string"}
""")

code(r"""
#@title 3 · Sube el Excel (.xlsx) con resumen, tono y tema
import io, re
import pandas as pd
from unidecode import unidecode

try:
    from google.colab import files
    subido = files.upload()
except ImportError:          # fuera de Colab: ARCHIVO_XLSX debe estar definido
    subido = {ARCHIVO_XLSX: open(ARCHIVO_XLSX, "rb").read()}

xlsx = [n for n in subido if n.lower().endswith((".xlsx", ".xlsm"))]
if not xlsx:
    raise SystemExit("❌ Sube un archivo .xlsx")
NOMBRE_ARCHIVO = xlsx[0]
hojas = pd.read_excel(io.BytesIO(subido[NOMBRE_ARCHIVO]), sheet_name=None, dtype=str)

ES_UNAL = APP_DESTINO == "UnalAPI"
TONOS = ["Positivo", "Negativo", "Neutro"]
TONOS_NUM = {"1": "Positivo", "0": "Neutro", "-1": "Negativo"}
TEMAS_UNAL = [
    "Vida universitaria", "Formación académica", "Investigación y ciencia",
    "Innovación y transferencia tecnológica", "Extensión y proyección social", "Internacionalización",
    "Política y gestión institucional", "Financiamiento y presupuesto", "Infraestructura y campus",
    "Tecnología e innovación digital", "Bienestar universitario", "Diversidad e inclusión",
    "Medio ambiente y sostenibilidad", "Relaciones con el Estado y política pública",
    "Conflicto, orden público y seguridad", "Cultura y patrimonio", "Salud pública y ciencias de la salud",
    "Opinión y análisis experto", "Reforma a la educación superior", "Acreditación y calidad educativa",
    "Propiedad intelectual y derechos de autor", "Relación universidad-empresa", "Crisis o emergencia institucional",
]
NO_ETIQUETA = {"", "-", "nan", "none", "sin clasificar", "duplicada", "n/a", "na", "no aplica"}


def clave(s):
    return re.sub(r"\s+", " ", unidecode(str(s or "")).lower()).strip()


def normalizar_etiqueta(valor, validas):
    k = clave(valor)
    for v in validas:
        if clave(v) == k:
            return v
    return None


def etiqueta(valor, campo):
    k = clave(valor)
    if k in NO_ETIQUETA:
        return None
    if campo == "tono":
        return TONOS_NUM.get(k) or normalizar_etiqueta(valor, TONOS)
    if ES_UNAL and SOLO_TAXONOMIA_UNAL:
        return normalizar_etiqueta(valor, TEMAS_UNAL)
    return re.sub(r"\s+", " ", str(valor)).strip()


CANDIDATAS = {
    "resumen": ["resumen - aclaracion", "resumen", "resumen aclaracion", "cuerpo", "contenido", "texto", "cuerpoes"],
    "titulo": ["titulo", "title", "titular"],
    "tono": ["tono", "tono ia", "sentimiento"],
    # En Nissan/Chery el .pkl de tema predice "Temas Generales - Tema" (el "Tema" final sale de Mapa_Temas)
    "tema": (["tema ia", "tema", "subtema", "tematica"] if ES_UNAL
             else ["temas generales - tema", "subtema", "tema"]),
}
FORZADAS = {"resumen": COL_RESUMEN, "titulo": COL_TITULO, "tono": COL_TONO, "tema": COL_TEMA}


def elegir_columna(df, campo):
    if FORZADAS[campo]:
        for c in df.columns:
            if clave(c) == clave(FORZADAS[campo]):
                return c
        if campo == "titulo":
            return None
    cols = sorted((c for c in df.columns if clave(c) in CANDIDATAS[campo]),
                  key=lambda c: CANDIDATAS[campo].index(clave(c)))
    if campo == "tema" and not ES_UNAL:
        return cols[0] if cols else None               # respeta la prioridad de nombres
    if campo in ("tono", "tema") and cols:              # p. ej. "Tono" (revisado) y "Tono IA"
        return max(cols, key=lambda c: df[c].map(lambda v: etiqueta(v, campo) is not None).sum())
    return cols[0] if cols else None


mejor = None
for nombre, df in hojas.items():
    cols = {c: elegir_columna(df, c) for c in CANDIDATAS}
    puntos = sum(cols[c] is not None for c in ("resumen", "tono", "tema")) * 10**7 + len(df)
    if cols["resumen"] and (cols["tono"] or cols["tema"]) and (mejor is None or puntos > mejor[0]):
        mejor = (puntos, nombre, df, cols)
if mejor is None:
    raise SystemExit("❌ No encontré columnas de resumen + tono/tema. Escribe sus nombres en el paso 2. "
                     f"Columnas disponibles: {[list(d.columns) for d in hojas.values()]}")
_, HOJA, datos, COLUMNAS = mejor
print(f"📄 {NOMBRE_ARCHIVO} · hoja «{HOJA}» · {len(datos):,} filas · app destino: {APP_DESTINO}")
for c, v in COLUMNAS.items():
    print(f"   {c:8s} → {v!r}")
if not COLUMNAS["titulo"]:
    print("ℹ️ Se entrena solo con el resumen (sin título).")
display(datos[[v for v in COLUMNAS.values() if v]].head(5))
""")

code(r"""
#@title 4 · Texto de entrada (igual al de la app), limpieza, deduplicación y partición
import numpy as np
from collections import Counter
from sklearn.model_selection import train_test_split

import nltk
try:
    nltk.data.find("corpora/stopwords")
except LookupError:
    nltk.download("stopwords", quiet=True)
from nltk.corpus import stopwords
STOP_ES = set(stopwords.words("spanish"))


def texto_para_embedding(titulo, resumen):
    # IDÉNTICO a textos.texto_para_embedding de UnalAPI
    t = str(titulo or "").strip()[:200]
    r = str(resumen or "").strip()[:2000]
    return f"Título: {t}\nResumen: {r}\nContenido: {r}"


def preprocess_text_for_topic(text):
    # IDÉNTICO a limpieza-nissan_chery/app.py
    if not isinstance(text, str):
        return ""
    tokens = re.findall(r"\b\w+\b", text.lower())
    return " ".join(t for t in tokens if t not in STOP_ES)


def texto_app(titulo, resumen, campo):
    if ES_UNAL:
        return texto_para_embedding(titulo, resumen)
    texto_ia = f"{titulo} {resumen}"                      # Título.fillna('') + ' ' + Resumen.fillna('')
    return preprocess_text_for_topic(texto_ia) if campo == "tema" else texto_ia


def limpiar(v):
    return "" if pd.isna(v) or str(v).strip().lower() == "nan" else str(v)


titulos = [limpiar(v) for v in (datos[COLUMNAS["titulo"]] if COLUMNAS["titulo"] else [""] * len(datos))]
resumenes = [limpiar(v) for v in datos[COLUMNAS["resumen"]]]

CONJUNTOS = {}
for campo in ("tema", "tono"):
    col = COLUMNAS[campo]
    if not col:
        print(f"⏭️  {campo}: no hay columna, no se entrena.")
        continue
    crudas = datos[col].tolist()
    etiquetas = [etiqueta(v, campo) for v in crudas]
    # Variantes de mayúsculas/tildes/espacios de una misma etiqueta → su forma más frecuente
    formas = {}
    for e in etiquetas:
        if e:
            formas.setdefault(clave(e), Counter())[e] += 1
    canonica = {k: c.most_common(1)[0][0] for k, c in formas.items()}
    unificadas = {e: canonica[clave(e)] for e in set(filter(None, etiquetas)) if canonica[clave(e)] != e}
    if unificadas:
        print(f"🔤 {campo}: etiquetas unificadas {unificadas}")
    etiquetas = [canonica[clave(e)] if e else None for e in etiquetas]
    descartadas = Counter(str(v).strip() for v, e in zip(crudas, etiquetas) if e is None and clave(v) not in NO_ETIQUETA)
    por_texto = {}       # deduplicación: mismo texto con etiquetas distintas → mayoría
    for t, r, y in zip(titulos, resumenes, etiquetas):
        if y and len(r.strip()) >= 20:
            x = texto_app(t, r, campo)
            por_texto.setdefault(clave(x), (x, Counter()))[1][y] += 1
    X = [x for x, _ in por_texto.values()]
    y = [c.most_common(1)[0][0] for _, c in por_texto.values()]
    conflictos = sum(len(c) > 1 for _, c in por_texto.values())
    conteo = Counter(y)
    raras = {k for k, n in conteo.items() if n < MIN_EJEMPLOS_POR_CLASE}
    if raras:
        print(f"⚠️  {campo}: clases con menos de {MIN_EJEMPLOS_POR_CLASE} ejemplos (se excluyen): {sorted(raras)}")
        X, y = [a for a, b in zip(X, y) if b not in raras], [b for b in y if b not in raras]
    if len(set(y)) < 2:
        print(f"❌ {campo}: menos de 2 clases con datos suficientes; no se entrena.")
        continue
    X_tmp, X_test, y_tmp, y_test = train_test_split(X, y, test_size=PORC_PRUEBA, stratify=y, random_state=SEMILLA)
    X_tr, X_val, y_tr, y_val = train_test_split(X_tmp, y_tmp, test_size=0.12, stratify=y_tmp, random_state=SEMILLA)
    CONJUNTOS[campo] = dict(X_tr=X_tr, y_tr=y_tr, X_val=X_val, y_val=y_val, X_test=X_test, y_test=y_test)
    print(f"\n✅ {campo.upper()}: {len(y):,} noticias únicas · {len(set(y))} clases · {conflictos} con etiquetas en conflicto · "
          f"entrenamiento {len(y_tr):,} / validación {len(y_val):,} / prueba {len(y_test):,}")
    if descartadas:
        print(f"   Etiquetas no reconocidas (descartadas): {dict(descartadas.most_common(10))}")
    display(pd.Series(conteo).sort_values(ascending=False).rename("noticias").to_frame())
if not CONJUNTOS:
    raise SystemExit("❌ No hay datos suficientes para entrenar.")
""")

code(r"""
#@title 5 · Candidato clásico: TF-IDF + SVM / regresión logística (scikit-learn, todos los núcleos)
import itertools, time, warnings
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score
from sklearn.pipeline import FeatureUnion, Pipeline
from sklearn.svm import LinearSVC
from tqdm.auto import tqdm

warnings.filterwarnings("ignore")


def pipeline_sklearn(clf, char=True):
    # Solo clases estándar de scikit-learn: el .pkl se carga en la app sin código extra
    vec = [("palabras", TfidfVectorizer(lowercase=True, strip_accents="unicode", ngram_range=(1, 2), min_df=2,
                                         max_df=0.95, sublinear_tf=True, max_features=200_000, token_pattern=r"\b\w+\b"))]
    if char:
        vec.append(("caracteres", TfidfVectorizer(lowercase=True, strip_accents="unicode", analyzer="char_wb",
                                                   ngram_range=(3, 5), min_df=2, sublinear_tf=True, max_features=300_000)))
    return Pipeline([("tfidf", FeatureUnion(vec)), ("clf", clf)])


def candidatos_sklearn():
    Cs_svm = [0.1, 0.3, 1.0, 3.0] if BUSQUEDA == "completa" else [0.3, 1.0]
    Cs_lr = [4.0, 16.0, 64.0] if BUSQUEDA == "completa" else [16.0]
    pesos = [None, "balanced"]
    for C, w in itertools.product(Cs_svm, pesos):
        yield f"SVM C={C} {w or ''}".strip(), lambda C=C, w=w: pipeline_sklearn(LinearSVC(C=C, class_weight=w, random_state=SEMILLA))
    for C, w in itertools.product(Cs_lr, pesos):
        yield f"LogReg C={C} {w or ''}".strip(), lambda C=C, w=w: pipeline_sklearn(
            LogisticRegression(C=C, class_weight=w, max_iter=4000, solver="lbfgs"))


def medir(modelo, X, y):
    pred = [str(p) for p in modelo.predict(X)]
    return accuracy_score(y, pred), f1_score(y, pred, average="macro"), pred


RESULTADOS = {campo: {} for campo in CONJUNTOS}
if MOTOR != "solo Model2Vec":
    for campo, d in CONJUNTOS.items():
        filas, mejor = [], None
        lista = list(candidatos_sklearn())
        barra = tqdm(lista, desc=f"{campo.upper()} · scikit-learn", unit="cfg")
        for nombre, crear in barra:
            m = crear().fit(d["X_tr"], d["y_tr"])
            acc, f1, _ = medir(m, d["X_val"], d["y_val"])
            filas.append({"config": nombre, "exactitud_val": acc, "f1_macro_val": f1})
            if mejor is None or (f1, acc) > (mejor[1], mejor[2]):
                mejor = (nombre, f1, acc, crear, m)
            barra.set_postfix(mejor_f1=f"{mejor[1]:.3f}")
        nombre, _, _, crear, m = mejor
        acc, f1, pred = medir(m, d["X_test"], d["y_test"])
        RESULTADOS[campo]["scikit-learn"] = dict(config=nombre, crear=crear, modelo=m, exactitud=acc, f1_macro=f1, pred=pred)
        print(f"🏁 {campo.upper()} · scikit-learn · {nombre} → PRUEBA exactitud {acc:.1%} · F1 macro {f1:.1%}")
        display(pd.DataFrame(filas).sort_values("f1_macro_val", ascending=False, kind="stable").head(5))
""")

code(r"""
#@title 6 · Candidato moderno: Model2Vec ajustado en GPU (búsqueda de hiperparámetros)
import functools, logging
from model2vec import StaticModel
from model2vec.train import StaticModelForClassification
import model2vec.train.trainer as _trainer

logging.getLogger("model2vec").setLevel(logging.WARNING)
_trainer.tqdm = functools.partial(tqdm, leave=False)   # barras por época que se limpian solas
BATCH = None if LOTE == "auto" else int(LOTE)

EN_CPU = DISPOSITIVO == "cpu"
if BUSQUEDA == "completa" and not EN_CPU:
    REJILLA = [dict(n_layers=n, hidden_dim=512, learning_rate=lr, token_dropout=td, class_weight=cw)
               for n, lr, td, cw in itertools.product([0, 1], [1e-3, 3e-3], [0.0, 0.1], [None, "balanced"])]
else:
    # En CPU solo se entrena la cabeza (embeddings congelados): admite una tasa de aprendizaje mayor
    REJILLA = [dict(n_layers=n, hidden_dim=512, learning_rate=3e-3 if EN_CPU else 1e-3, token_dropout=0.1, class_weight=cw)
               for n, cw in itertools.product([0, 1], [None, "balanced"])]


def entrenar_m2v(cfg, X, y, X_val, y_val):
    cfg = dict(cfg)
    clf = StaticModelForClassification.from_static_model(
        model=BASE, n_layers=cfg.pop("n_layers"), hidden_dim=cfg.pop("hidden_dim"), max_length=MAX_TOKENS,
        freeze=EN_CPU)
    return clf.fit(X, y, X_val=X_val, y_val=y_val, batch_size=BATCH, device=DISPOSITIVO, max_epochs=MAX_EPOCAS,
                   random_seed=SEMILLA, early_stopping_patience=5, **cfg)


if MOTOR != "solo scikit-learn":
    print("⬇️  Descargando el modelo base…")
    BASE = StaticModel.from_pretrained(MODELO_BASE)
    print(f"   {MODELO_BASE}: vocabulario {len(BASE.tokens):,} · dimensión {BASE.dim}")
    for campo, d in CONJUNTOS.items():
        filas, mejor = [], None
        t0 = time.time()
        barra = tqdm(REJILLA, desc=f"{campo.upper()} · Model2Vec ({DISPOSITIVO})", unit="cfg")
        for cfg in barra:
            clf = entrenar_m2v(cfg, d["X_tr"], d["y_tr"], d["X_val"], d["y_val"])
            acc, f1, _ = medir(clf, d["X_val"], d["y_val"])
            filas.append({**cfg, "exactitud_val": acc, "f1_macro_val": f1})
            if mejor is None or (f1, acc) > (mejor[1], mejor[2]):
                mejor = (cfg, f1, acc, clf)
            extra = {"vram": f"{torch.cuda.max_memory_allocated() / 1024**3:.1f}GB"} if DISPOSITIVO == "cuda" else {}
            barra.set_postfix(mejor_f1=f"{mejor[1]:.3f}", **extra)
        cfg, _, _, clf = mejor
        acc, f1, pred = medir(clf, d["X_test"], d["y_test"])
        RESULTADOS[campo]["Model2Vec"] = dict(config=cfg, modelo=clf, exactitud=acc, f1_macro=f1, pred=pred)
        print(f"🏁 {campo.upper()} · Model2Vec · {cfg} → PRUEBA exactitud {acc:.1%} · F1 macro {f1:.1%} · {time.time() - t0:.0f}s")
        display(pd.DataFrame(filas).sort_values("f1_macro_val", ascending=False, kind="stable").head(5))
""")

code(r"""
#@title 7 · Comparación en noticias no vistas, reporte por clase y matriz de confusión
from sklearn.metrics import classification_report

GANADOR = {}
for campo, res in RESULTADOS.items():
    tabla = pd.DataFrame({m: {"exactitud": r["exactitud"], "F1 macro": r["f1_macro"], "configuración": str(r["config"])}
                          for m, r in res.items()}).T
    if MOTOR.startswith("automático") and {"scikit-learn", "Model2Vec"} <= set(res):
        mejora = (res["Model2Vec"]["f1_macro"] - res["scikit-learn"]["f1_macro"]) * 100
        GANADOR[campo] = "Model2Vec" if mejora >= MARGEN_MODEL2VEC else "scikit-learn"
    else:
        GANADOR[campo] = next(iter(res))
    r = res[GANADOR[campo]]
    d = CONJUNTOS[campo]
    print(f"\n════════ {campo.upper()} · ganador: {GANADOR[campo]} ════════")
    display(tabla)
    print(classification_report(d["y_test"], r["pred"], zero_division=0, digits=3))
    matriz = pd.crosstab(pd.Series(d["y_test"], name="real"), pd.Series(r["pred"], name="predicho"))
    display(matriz.style.background_gradient(cmap="Oranges", axis=1))
    errores = Counter((a, b) for a, b in zip(d["y_test"], r["pred"]) if a != b)
    if errores:
        print("Confusiones más frecuentes:")
        for (a, b), n in errores.most_common(8):
            print(f"  {n:3d}  {a} → {b}")
""")

code(r"""
#@title 8 · Modelo final, compresión y exportación de los .pkl (verificados como los carga la app)
import os, copy, joblib, datetime
from model2vec.model import quantize_model

RE_LATINO = re.compile(r"(?:[^\w]|[0-9_a-zA-ZÀ-ɏḀ-ỿ])+")
NOMBRES = ({"tono": "modelos/modelo_tono.pkl", "tema": "modelos/modelo_tema.pkl"} if ES_UNAL
           else {"tono": "pipeline_sentimiento.pkl", "tema": "pipeline_tema.pkl"})


def comprimir(pipe, textos_vistos):
    # Poda el vocabulario de Model2Vec y cuantiza; devuelve un pipeline nuevo
    pipe = copy.copy(pipe)
    m = pipe.model
    if PODA_VOCABULARIO != "ninguna":
        keep = set()
        for i in range(0, len(textos_vistos), 2048):
            for enc in m.tokenizer.encode_batch(textos_vistos[i:i + 2048], add_special_tokens=False):
                keep.update(enc.ids)
        if PODA_VOCABULARIO == "latino":
            keep |= {i for i, tok in enumerate(m.tokens) if RE_LATINO.fullmatch(tok)}
        if m.unk_token_id is not None:
            keep.add(m.unk_token_id)
        keep = np.array(sorted(keep))
        base_map = m.token_mapping if m.token_mapping is not None else np.arange(len(m.tokens))
        filas = np.unique(base_map[keep])
        nueva = np.full(len(m.tokens), len(filas), dtype=np.int32)      # tokens podados → vector cero
        pos = {f: j for j, f in enumerate(filas)}
        nueva[keep] = [pos[f] for f in base_map[keep]]
        vec = np.vstack([np.asarray(m.embedding)[filas], np.zeros((1, m.embedding.shape[1]), m.embedding.dtype)])
        m = StaticModel(vectors=vec, tokenizer=m.tokenizer, config=m.config, normalize=m.normalize,
                        weights=m.weights, token_mapping=nueva, max_length=m.max_length)
    if GUARDAR_EN != "float32":
        m = quantize_model(m, quantize_to=GUARDAR_EN)
    pipe.model = m
    return pipe


os.makedirs("modelos", exist_ok=True)
INFORME = {}
for campo, motor in tqdm(GANADOR.items(), desc="Exportando .pkl"):
    d, r = CONJUNTOS[campo], RESULTADOS[campo][motor]
    todo_X, todo_y = d["X_tr"] + d["X_test"], d["y_tr"] + d["y_test"]
    acc_final = r["exactitud"]
    if motor == "scikit-learn":
        final = r["crear"]().fit(todo_X, todo_y) if REENTRENAR_CON_TODO else r["modelo"]
    else:
        # Pérdida por compresión medida SIN ver el vocabulario de prueba
        comp = comprimir(r["modelo"].to_pipeline(), d["X_tr"] + d["X_val"])
        acc_final = accuracy_score(d["y_test"], [str(p) for p in comp.predict(d["X_test"])])
        clf = entrenar_m2v(r["config"], todo_X, todo_y, d["X_val"], d["y_val"]) if REENTRENAR_CON_TODO else r["modelo"]
        final = comprimir(clf.to_pipeline(), todo_X + d["X_val"])
        final.model.config = {**final.model.config, "metricas": {
            "campo": campo, "exactitud_prueba": round(r["exactitud"], 4), "f1_macro_prueba": round(r["f1_macro"], 4),
            "archivo": NOMBRE_ARCHIVO, "entrenado": datetime.datetime.now().isoformat(timespec="minutes"),
            "modelo_base": MODELO_BASE, "app": APP_DESTINO}}
    ruta = NOMBRES[campo]
    os.makedirs(os.path.dirname(ruta) or ".", exist_ok=True)
    joblib.dump(final, ruta, compress=3)
    # Verificación: se recarga y se usa exactamente como en la app
    cargado = joblib.load(ruta)
    t0 = time.time()
    pred = [str(p) for p in cargado.predict(d["X_test"])]
    vel = len(pred) / max(time.time() - t0, 1e-6)
    assert hasattr(cargado, "classes_") and (hasattr(cargado, "decision_function") or hasattr(cargado, "predict_proba"))
    mb = os.path.getsize(ruta) / 1024**2
    INFORME[campo] = {"archivo": ruta, "modelo": motor, "MB": round(mb, 1), "exactitud_prueba": r["exactitud"],
                      "F1_macro_prueba": r["f1_macro"], "exactitud_exportado": acc_final,
                      "noticias/s CPU": int(vel)}
    if mb > 100:
        print(f"⚠️ {ruta} pesa {mb:.0f} MB y GitHub no acepta archivos de más de 100 MB: "
              "usa PODA_VOCABULARIO='datos' o GUARDAR_EN='int8' y vuelve a ejecutar desde el paso 8.")

display(pd.DataFrame(INFORME).T)
if REENTRENAR_CON_TODO:
    print("ℹ️  Las métricas son del modelo evaluado antes de reentrenar con el conjunto de prueba (estimación honesta).")
""")

code(r"""
#@title 9 · Descargar los .pkl e instrucciones para la app
import model2vec

USA_M2V = "Model2Vec" in GANADOR.values()
print("📦 Archivos generados:")
for campo, info in INFORME.items():
    print(f"   {info['archivo']}  ({info['modelo']}, {info['MB']} MB)")
print(f"\n📌 En la app ({APP_DESTINO}):")
if ES_UNAL:
    print("   1. Copia los archivos a la carpeta  modelos/  del repositorio.")
    print("   2. La app propone el modo «Solo Modelos PKL» y los usa sin API key.")
else:
    print("   1. Reemplaza  pipeline_sentimiento.pkl  y  pipeline_tema.pkl  en la raíz del repositorio.")
    print("   2. No hay que cambiar app.py: los nuevos .pkl reciben el mismo texto y devuelven las mismas etiquetas.")
print("   3. Fija estas versiones en requirements.txt para que el .pkl se cargue igual que en Colab:")
print(f"        scikit-learn=={sklearn.__version__}")
if USA_M2V:
    print(f"        model2vec=={model2vec.__version__}")

try:
    from google.colab import files
    for info in INFORME.values():
        files.download(info["archivo"])
except ImportError:
    pass
""")

nb = {
    "nbformat": 4, "nbformat_minor": 0,
    "metadata": {"accelerator": "GPU", "colab": {"provenance": [], "gpuType": "T4"},
                 "kernelspec": {"name": "python3", "display_name": "Python 3"},
                 "language_info": {"name": "python"}},
    "cells": celdas,
}
with open(sys.argv[1], "w", encoding="utf-8") as f:
    json.dump(nb, f, ensure_ascii=False, indent=1)
print("ok", len(celdas), "celdas")

if len(sys.argv) > 2:   # versión .py: todas las celdas de código en un solo script
    intro = "".join(celdas[0]["source"])
    partes = [
        '"""\n'
        "ENTRENAMIENTO DE LOS .pkl DE TONO Y TEMA (Colab)\n\n"
        "Uso: en Google Colab activa la GPU (Entorno de ejecución → Cambiar tipo de entorno → GPU),\n"
        "pega TODO este archivo en una celda y ejecútala. Te pedirá el .xlsx.\n"
        "Antes de ejecutar, ajusta los parámetros de la sección 2 (APP_DESTINO, MOTOR, columnas…).\n\n"
        "Archivo generado por colab/construir_notebook.py: no lo edites a mano.\n"
        '"""\n'
        "try:\n    display\nexcept NameError:          # fuera de Colab/Jupyter\n    display = print\n"
    ]
    for c in celdas[1:]:
        if c["cell_type"] != "code":
            continue
        src = "".join(c["source"])
        titulo = src.splitlines()[0].replace("#@title", "").strip()
        partes.append(f"\n\n# %% {'=' * 70}\n# {titulo}\n# {'=' * 73}\n" + src + "\n")
    with open(sys.argv[2], "w", encoding="utf-8") as f:
        f.write("".join(partes))
    print("ok", sys.argv[2])
