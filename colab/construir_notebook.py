"""
Genera colab/entrenar_model2vec.ipynb a partir de las celdas definidas aquí.
Para cambiar el notebook, edita este archivo y ejecuta:
    python colab/construir_notebook.py colab/entrenar_model2vec.ipynb
"""
import json
import sys

celdas = []


def md(texto):
    celdas.append({"cell_type": "markdown", "metadata": {}, "source": texto.strip("\n").splitlines(True)})


def code(texto, titulo=None):
    meta = {"cellView": "form"} if titulo else {}
    celdas.append({"cell_type": "code", "metadata": meta, "execution_count": None, "outputs": [],
                   "source": texto.strip("\n").splitlines(True)})


md(r"""
# Entrenamiento de los .pkl de TONO y TEMA (Model2Vec + GPU) · UNAL

Genera **`modelo_tono.pkl`** y **`modelo_tema.pkl`** a partir de un Excel con noticias ya clasificadas.
La app los usa en el modo **"Solo Modelos PKL"**, sin API key, sin GPU y sin `torch`.
Si los subes a la carpeta `modelos/` del repositorio, la app los carga sola.

**Antes de empezar:** *Entorno de ejecución → Cambiar tipo de entorno de ejecución → **GPU*** (T4, L4 o A100).
Luego *Entorno de ejecución → **Ejecutar todo***. El paso 3 te pedirá el archivo `.xlsx`.

El Excel debe tener columnas de **resumen**, **tono** y **tema**. El **título** es opcional; si existe, se usa,
igual que en la app. Las columnas se detectan por nombre (`Resumen - Aclaracion`, `Resumen`, `Tono`,
`Tono IA`, `Tema`, `Tema IA`, `Título`…). Si se llaman distinto, escríbelas en el paso 2.
""")

code(r"""
#@title 1 · Instalación silenciosa
!pip install -q "model2vec[train]==0.11.0" openpyxl > /tmp/pip.log 2>&1 && echo "✅ Dependencias instaladas" || (tail -n 30 /tmp/pip.log; exit 1)
""", titulo=True)

code(r"""
#@title 1b · GPU
import torch, subprocess

PERMITIR_CPU = False  #@param {type:"boolean"}

if torch.cuda.is_available():
    gpu = torch.cuda.get_device_properties(0)
    print(f"✅ GPU: {gpu.name} · {gpu.total_memory / 1024**3:.1f} GB · torch {torch.__version__}")
    torch.backends.cuda.matmul.allow_tf32 = True   # matmul más rápido en Ampere+ (L4/A100) sin perder precisión útil
    torch.backends.cudnn.allow_tf32 = True
    torch.backends.cudnn.benchmark = True
    DISPOSITIVO = "cuda"
elif PERMITIR_CPU:
    print("⚠️ Sin GPU: se entrenará en CPU (más lento).")
    DISPOSITIVO = "cpu"
else:
    raise SystemExit("❌ No hay GPU. Ve a Entorno de ejecución → Cambiar tipo de entorno → GPU y vuelve a ejecutar todo.")
""", titulo=True)

code(r"""
#@title 2 · Parámetros
MODELO_BASE = "minishlab/potion-multilingual-128M"  #@param ["minishlab/potion-multilingual-128M"] {allow-input: true}
#@markdown **Búsqueda de hiperparámetros**: *completa* prueba 16 configuraciones por modelo (más precisión), *rápida* 4.
BUSQUEDA = "completa"  #@param ["completa", "rápida"]
#@markdown Tamaño de lote: *auto* lo ajusta al número de noticias (mejor precisión); un número fijo (p. ej. 1024) usa más la GPU.
LOTE = "auto"  #@param ["auto", "128", "256", "512", "1024", "2048"]
MAX_TOKENS = 2048  #@param {type:"integer"}
#@markdown **Tamaño del .pkl** (GitHub admite archivos de hasta 100 MB):
#@markdown *latino* elimina del vocabulario los alfabetos que no aparecen en noticias en español (chino, cirílico, árabe…), sin perder palabras latinas;
#@markdown *datos* deja solo las palabras vistas en tu Excel (mucho más pequeño, puede perder algo de precisión); *ninguna* no poda.
PODA_VOCABULARIO = "latino"  #@param ["latino", "datos", "ninguna"]
#@markdown Precisión numérica: *float16* ≈ la mitad de tamaño sin pérdida apreciable; *int8* ≈ la cuarta parte.
GUARDAR_EN = "float16"  #@param ["float16", "int8", "float32"]
PORC_PRUEBA = 0.15  #@param {type:"slider", min:0.05, max:0.3, step:0.05}
MIN_EJEMPLOS_POR_CLASE = 5  #@param {type:"integer"}
#@markdown Solo aceptar los 23 temas oficiales (las filas con otros temas se descartan y se listan).
SOLO_TAXONOMIA_UNAL = True  #@param {type:"boolean"}
#@markdown Reentrenar el modelo final con entrenamiento + prueba (recomendado).
REENTRENAR_CON_TODO = True  #@param {type:"boolean"}
SEMILLA = 42  #@param {type:"integer"}
#@markdown ---
#@markdown Nombres de columnas (déjalos vacíos para detectarlos automáticamente):
COL_RESUMEN = ""  #@param {type:"string"}
COL_TITULO = ""  #@param {type:"string"}
COL_TONO = ""  #@param {type:"string"}
COL_TEMA = ""  #@param {type:"string"}
""", titulo=True)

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

xlsx = [n for n in subido if n.lower().endswith(".xlsx")]
if not xlsx:
    raise SystemExit("❌ Sube un archivo .xlsx")
NOMBRE_ARCHIVO = xlsx[0]
hojas = pd.read_excel(io.BytesIO(subido[NOMBRE_ARCHIVO]), sheet_name=None, dtype=str)

TONOS = ["Positivo", "Negativo", "Neutro"]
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
NO_ETIQUETA = {"", "-", "nan", "none", "sin clasificar", "duplicada", "n/a", "na"}


def clave(s):
    return re.sub(r"\s+", " ", unidecode(str(s or "")).lower()).strip()


def normalizar_etiqueta(valor, validas):
    k = clave(valor)
    for v in validas:
        if clave(v) == k:
            return v
    return None


def etiqueta(valor, campo):
    if clave(valor) in NO_ETIQUETA:
        return None
    if campo == "tono":
        return normalizar_etiqueta(valor, TONOS)
    if SOLO_TAXONOMIA_UNAL:
        return normalizar_etiqueta(valor, TEMAS_UNAL)
    return str(valor).strip()


CANDIDATAS = {
    "resumen": ["resumen - aclaracion", "resumen", "resumen aclaracion", "cuerpo", "contenido", "texto", "cuerpoes"],
    "titulo": ["titulo", "title", "titular"],
    "tono": ["tono", "tono ia", "sentimiento"],
    "tema": ["tema", "tema ia", "subtema", "tematica"],
}
FORZADAS = {"resumen": COL_RESUMEN, "titulo": COL_TITULO, "tono": COL_TONO, "tema": COL_TEMA}


def elegir_columna(df, campo):
    if FORZADAS[campo]:
        return FORZADAS[campo] if FORZADAS[campo] in df.columns else None
    cols = [c for c in df.columns if clave(c) in CANDIDATAS[campo]]
    if campo in ("tono", "tema") and cols:      # p. ej. "Tono" (revisado) y "Tono IA": gana la que tenga más etiquetas válidas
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
USAR_TITULO = COLUMNAS["titulo"] is not None
print(f"📄 {NOMBRE_ARCHIVO} · hoja «{HOJA}» · {len(datos):,} filas")
for c, v in COLUMNAS.items():
    print(f"   {c:8s} → {v!r}")
display(datos[[v for v in COLUMNAS.values() if v]].head(5))
""", titulo=True)

code(r"""
#@title 4 · Limpieza, deduplicación y partición estratificada
import numpy as np
from collections import Counter
from sklearn.model_selection import train_test_split

def texto_para_embedding(titulo, resumen):
    # IDÉNTICO a textos.texto_para_embedding de la app: es el texto que la app le pasa al .pkl
    t = str(titulo or "").strip()[:200]
    r = str(resumen or "").strip()[:2000]
    return f"Título: {t}\nResumen: {r}\nContenido: {r}"


def limpiar(v):
    return "" if pd.isna(v) or str(v).strip().lower() == "nan" else str(v)


textos_todos = [
    texto_para_embedding(limpiar(t), limpiar(r))
    for t, r in zip(datos[COLUMNAS["titulo"]] if USAR_TITULO else [""] * len(datos), datos[COLUMNAS["resumen"]])
]

CONJUNTOS = {}
for campo in ("tema", "tono"):
    col = COLUMNAS[campo]
    if not col:
        print(f"⏭️  {campo}: no hay columna, no se entrena.")
        continue
    crudas = datos[col].tolist()
    etiquetas = [etiqueta(v, campo) for v in crudas]
    descartadas = Counter(str(v).strip() for v, e in zip(crudas, etiquetas) if e is None and clave(v) not in NO_ETIQUETA)
    # Deduplicación: el mismo texto con etiquetas distintas se resuelve por mayoría
    por_texto = {}
    for x, y in zip(textos_todos, etiquetas):
        if y and len(x) >= 45:      # descarta filas sin resumen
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
    print(f"\n✅ {campo.upper()}: {len(y):,} noticias únicas · {len(set(y))} clases · "
          f"{conflictos} textos con etiquetas en conflicto · entrenamiento {len(y_tr):,} / validación {len(y_val):,} / prueba {len(y_test):,}")
    if descartadas:
        print(f"   Etiquetas no reconocidas (descartadas): {dict(descartadas.most_common(10))}")
    display(pd.Series(conteo).sort_values(ascending=False).rename("noticias").to_frame())
if not CONJUNTOS:
    raise SystemExit("❌ No hay datos suficientes para entrenar.")
""", titulo=True)

code(r"""
#@title 5 · Entrenamiento en GPU con búsqueda de hiperparámetros
import functools, itertools, logging, time, warnings
from sklearn.metrics import accuracy_score, f1_score
from tqdm.auto import tqdm
from model2vec import StaticModel
from model2vec.train import StaticModelForClassification
import model2vec.train.trainer as _trainer

warnings.filterwarnings("ignore")
logging.getLogger("model2vec").setLevel(logging.WARNING)
_trainer.tqdm = functools.partial(tqdm, leave=False)   # barras de época que se limpian solas

print("⬇️  Descargando el modelo base…")
BASE = StaticModel.from_pretrained(MODELO_BASE)
print(f"   {MODELO_BASE}: vocabulario {len(BASE.tokens):,} · dimensión {BASE.dim}")

if BUSQUEDA == "completa":
    REJILLA = [dict(n_layers=n, hidden_dim=512, learning_rate=lr, token_dropout=td, class_weight=cw)
               for n, lr, td, cw in itertools.product([0, 1], [1e-3, 3e-3], [0.0, 0.1], [None, "balanced"])]
else:
    REJILLA = [dict(n_layers=n, hidden_dim=512, learning_rate=1e-3, token_dropout=0.1, class_weight=cw)
               for n, cw in itertools.product([0, 1], [None, "balanced"])]
BATCH = None if LOTE == "auto" else int(LOTE)


def entrenar(cfg, X, y, X_val, y_val):
    cfg = dict(cfg)
    clf = StaticModelForClassification.from_static_model(
        model=BASE, n_layers=cfg.pop("n_layers"), hidden_dim=cfg.pop("hidden_dim"), max_length=MAX_TOKENS)
    return clf.fit(X, y, X_val=X_val, y_val=y_val, batch_size=BATCH, device=DISPOSITIVO,
                   random_seed=SEMILLA, early_stopping_patience=5, **cfg)


def medir(clf, X, y):
    pred = list(clf.predict(X, batch_size=4096))
    return accuracy_score(y, pred), f1_score(y, pred, average="macro"), pred


RESULTADOS = {}
for campo, d in CONJUNTOS.items():
    filas, mejor = [], None
    t0 = time.time()
    barra = tqdm(REJILLA, desc=f"{campo.upper()} · configuraciones", unit="cfg")
    for cfg in barra:
        clf = entrenar(cfg, d["X_tr"], d["y_tr"], d["X_val"], d["y_val"])
        acc, f1, _ = medir(clf, d["X_val"], d["y_val"])
        filas.append({**cfg, "exactitud_val": acc, "f1_macro_val": f1})
        if mejor is None or (f1, acc) > (mejor[1], mejor[2]):
            mejor = (cfg, f1, acc, clf)
        barra.set_postfix(mejor_f1=f"{mejor[1]:.3f}", mejor_acc=f"{mejor[2]:.3f}")
        if DISPOSITIVO == "cuda":
            barra.set_postfix(mejor_f1=f"{mejor[1]:.3f}", mejor_acc=f"{mejor[2]:.3f}",
                              vram=f"{torch.cuda.max_memory_allocated() / 1024**3:.1f}GB")
    cfg, _, _, clf = mejor
    acc, f1, pred = medir(clf, d["X_test"], d["y_test"])
    RESULTADOS[campo] = dict(cfg=cfg, exactitud=acc, f1_macro=f1, pred_test=pred, modelo=clf,
                             segundos=time.time() - t0)
    print(f"\n🏁 {campo.upper()} · mejor configuración {cfg}")
    print(f"   PRUEBA (datos no vistos): exactitud {acc:.1%} · F1 macro {f1:.1%} · {time.time() - t0:.0f}s")
    display(pd.DataFrame(filas).sort_values("f1_macro_val", ascending=False, kind="stable").head(5))
""", titulo=True)

code(r"""
#@title 6 · Reporte por clase y matriz de confusión (conjunto de prueba)
from sklearn.metrics import classification_report

for campo, r in RESULTADOS.items():
    d = CONJUNTOS[campo]
    print(f"\n════════ {campo.upper()} ════════")
    print(classification_report(d["y_test"], r["pred_test"], zero_division=0, digits=3))
    matriz = pd.crosstab(pd.Series(d["y_test"], name="real"), pd.Series(r["pred_test"], name="predicho"))
    display(matriz.style.background_gradient(cmap="Oranges", axis=1))
    errores = Counter((a, b) for a, b in zip(d["y_test"], r["pred_test"]) if a != b)
    if errores:
        print("Confusiones más frecuentes:")
        for (a, b), n in errores.most_common(8):
            print(f"  {n:3d}  {a} → {b}")
""", titulo=True)

code(r"""
#@title 7 · Modelo final, compresión y exportación a .pkl (sin torch)
import os, joblib, datetime
from model2vec import StaticModel
from model2vec.model import quantize_model

RE_LATINO = re.compile(r"(?:[^\w]|[0-9_a-zA-ZÀ-ɏḀ-ỿ])+")


def ids_de_textos(modelo, textos):
    ids = set()
    for i in range(0, len(textos), 2048):
        for enc in modelo.tokenizer.encode_batch(textos[i:i + 2048], add_special_tokens=False):
            ids.update(enc.ids)
    return ids


def comprimir(pipe, textos_vistos):
    # Poda el vocabulario y cuantiza; devuelve un pipeline nuevo (el original no cambia)
    import copy
    pipe = copy.copy(pipe)
    m = pipe.model
    if PODA_VOCABULARIO != "ninguna":
        keep = ids_de_textos(m, textos_vistos)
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
for campo, r in tqdm(RESULTADOS.items(), desc="Exportando .pkl"):
    d = CONJUNTOS[campo]
    # 1) Pérdida por compresión, medida con el modelo evaluado y SIN ver el vocabulario de prueba
    comp = comprimir(r["modelo"].to_pipeline(), d["X_tr"] + d["X_val"])
    acc_comp = accuracy_score(d["y_test"], list(comp.predict(d["X_test"])))
    # 2) Modelo final
    clf = r["modelo"]
    if REENTRENAR_CON_TODO:
        clf = entrenar(r["cfg"], d["X_tr"] + d["X_test"], d["y_tr"] + d["y_test"], d["X_val"], d["y_val"])
    final = comprimir(clf.to_pipeline(), d["X_tr"] + d["X_val"] + d["X_test"])
    final.model.config = {**final.model.config, "unal": {
        "campo": campo, "exactitud_prueba": round(r["exactitud"], 4), "f1_macro_prueba": round(r["f1_macro"], 4),
        "exactitud_comprimido": round(acc_comp, 4), "clases": sorted(set(d["y_tr"])), "archivo": NOMBRE_ARCHIVO,
        "entrenado": datetime.datetime.now().isoformat(timespec="minutes"), "modelo_base": MODELO_BASE}}
    ruta = f"modelos/modelo_{campo}.pkl"
    joblib.dump(final, ruta, compress=3)
    # 3) Verificación: se recarga como lo hace la app (joblib.load + predict) y se mide la velocidad en CPU
    cargado = joblib.load(ruta)
    t0 = time.time()
    _ = cargado.predict(d["X_test"])
    vel = len(d["X_test"]) / max(time.time() - t0, 1e-6)
    mb = os.path.getsize(ruta) / 1024**2
    INFORME[campo] = dict(archivo=ruta, MB=round(mb, 1), exactitud_prueba=r["exactitud"], f1_macro=r["f1_macro"],
                          exactitud_comprimido=acc_comp, noticias_por_seg_cpu=int(vel))
    if mb > 100:
        print(f"⚠️ {ruta} pesa {mb:.0f} MB: GitHub no acepta archivos de más de 100 MB. "
              "Usa PODA_VOCABULARIO='datos' o GUARDAR_EN='int8' y vuelve a ejecutar el paso 7.")

display(pd.DataFrame(INFORME).T.style.format({"exactitud_prueba": "{:.1%}", "f1_macro": "{:.1%}",
                                               "exactitud_comprimido": "{:.1%}"}))
if REENTRENAR_CON_TODO:
    print("ℹ️  Las métricas son del modelo evaluado antes de reentrenar con el conjunto de prueba (estimación honesta).")
""", titulo=True)

code(r"""
#@title 8 · Descargar los .pkl
try:
    from google.colab import files
    for campo in INFORME:
        files.download(f"modelos/modelo_{campo}.pkl")
except ImportError:
    pass
print("Listo. Opciones para usarlos en la app:\n"
      "  • Súbelos a la carpeta  modelos/  del repositorio (la app los carga sola en «Solo Modelos PKL»).\n"
      "  • O cárgalos en la app con los botones «Modelo de Sentimiento (.pkl)» y «Modelo de Temas (.pkl)».")
""", titulo=True)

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
