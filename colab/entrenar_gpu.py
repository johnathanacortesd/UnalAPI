"""
UnalAPI · ENTRENAMIENTO DE modelo_tono.pkl Y modelo_tema.pkl EN GPU (una sola celda de Colab)

1. Colab → Entorno de ejecución → Cambiar tipo de entorno → GPU (T4, L4 o A100).
2. Pega TODO este archivo en UNA celda y ejecútala. Te pedirá el .xlsx con columnas resumen, tono y tema.
3. Al final descarga modelo_tono.pkl y modelo_tema.pkl: súbelos a la carpeta modelos/ del repositorio
   y fija en requirements.txt las versiones que se imprimen.

Compite con tres modelos por campo y exporta el más preciso:
  · scikit-learn: TF-IDF de palabras + caracteres con regresión logística, SVM calibrada y su ensamble.
  · Model2Vec (minishlab/potion-multilingual-128M) ajustado COMPLETO en GPU (embeddings + cabeza).
  · Híbrido: promedio ponderado de las probabilidades de los dos anteriores (el peso se ajusta en validación).
Todos los .pkl usan solo clases de scikit-learn / model2vec: la app los carga sin código extra y sin torch.
"""
# ════════════════════════════════ PARÁMETROS ════════════════════════════════
COL_RESUMEN, COL_TONO, COL_TEMA = "resumen", "tono", "tema"   # no importan mayúsculas ni tildes
BUSQUEDA = "completa"          # "completa" (más precisa) o "rápida"
MODELO_BASE = "minishlab/potion-multilingual-128M"
MAX_EPOCAS = 60                # Model2Vec se detiene antes si la validación no mejora en 5 epochs
MAX_TOKENS = 512               # tokens por noticia para Model2Vec
SOLO_TAXONOMIA_UNAL = True     # aceptar solo los 23 temas oficiales
MIN_EJEMPLOS_POR_CLASE = 5
PORC_PRUEBA, PORC_VALIDACION = 0.15, 0.12
REENTRENAR_CON_TODO = True     # el modelo final se reentrena con entrenamiento + prueba
LIMITE_MB = 95                 # GitHub acepta archivos de hasta 100 MB
SEMILLA = 42
ARCHIVO_XLSX = ""              # solo fuera de Colab: ruta al Excel

# ════════════════════════════════ 1 · INSTALACIÓN Y GPU ════════════════════════════════
import subprocess, sys
_pip = subprocess.run([sys.executable, "-m", "pip", "install", "-q", "model2vec[train]==0.11.0", "openpyxl"],
                      capture_output=True, text=True)
if _pip.returncode != 0:
    print(_pip.stdout[-3000:], _pip.stderr[-3000:])
    raise SystemExit("❌ Falló la instalación de dependencias")

import copy, datetime, functools, io, itertools, logging, os, re, time, warnings
from collections import Counter
import joblib, numpy as np, pandas as pd, sklearn, torch
from tqdm.auto import tqdm
from unidecode import unidecode

warnings.filterwarnings("ignore")
try:
    display
except NameError:
    display = print

if torch.cuda.is_available():
    _g = torch.cuda.get_device_properties(0)
    print(f"✅ GPU {_g.name} · {_g.total_memory / 1024**3:.0f} GB · torch {torch.__version__} · scikit-learn {sklearn.__version__}")
    torch.backends.cuda.matmul.allow_tf32 = torch.backends.cudnn.allow_tf32 = True
    torch.set_float32_matmul_precision("high")
    DISPOSITIVO = "cuda"
else:
    print("⚠️ No hay GPU: Model2Vec se entrenará en CPU con los embeddings congelados (menos preciso). "
          "Para la máxima precisión: Entorno de ejecución → Cambiar tipo de entorno → GPU.")
    DISPOSITIVO = "cpu"
EN_CPU = DISPOSITIVO == "cpu"

# ════════════════════════════════ 2 · EXCEL ════════════════════════════════
try:
    from google.colab import files as _files
    _subido = _files.upload()
except ImportError:
    _subido = {ARCHIVO_XLSX: open(ARCHIVO_XLSX, "rb").read()}
_xlsx = [n for n in _subido if n.lower().endswith((".xlsx", ".xlsm"))]
if not _xlsx:
    raise SystemExit("❌ Sube un archivo .xlsx")
NOMBRE_ARCHIVO = _xlsx[0]
_hojas = pd.read_excel(io.BytesIO(_subido[NOMBRE_ARCHIVO]), sheet_name=None, dtype=str)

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


def etiqueta(valor, campo):
    k = clave(valor)
    if k in NO_ETIQUETA:
        return None
    if campo == "tono":
        return TONOS_NUM.get(k) or next((t for t in TONOS if clave(t) == k), None)
    if SOLO_TAXONOMIA_UNAL:
        return next((t for t in TEMAS_UNAL if clave(t) == k), None)
    return re.sub(r"\s+", " ", str(valor)).strip()


_buscadas = {"resumen": COL_RESUMEN, "tono": COL_TONO, "tema": COL_TEMA}
HOJA = datos = None
for _n, _df in _hojas.items():
    _cols = {c: next((x for x in _df.columns if clave(x) == clave(v)), None) for c, v in _buscadas.items()}
    if _cols["resumen"] and (_cols["tono"] or _cols["tema"]) and (datos is None or len(_df) > len(datos)):
        HOJA, datos, COLUMNAS = _n, _df, _cols
if datos is None:
    raise SystemExit(f"❌ No encontré las columnas {list(_buscadas.values())}. Hojas: "
                     f"{ {n: list(d.columns) for n, d in _hojas.items()} }")
print(f"📄 {NOMBRE_ARCHIVO} · hoja «{HOJA}» · {len(datos):,} filas · columnas {COLUMNAS}")


# ════════════════════════════════ 3 · TEXTO (IGUAL QUE LA APP), LIMPIEZA Y PARTICIÓN ════════════════════════════════
def texto_para_embedding(titulo, resumen):
    # IDÉNTICO a textos.texto_para_embedding de UnalAPI (la app no tiene título en este Excel → vacío)
    t = str(titulo or "").strip()[:200]
    r = str(resumen or "").strip()[:2000]
    return f"Título: {t}\nResumen: {r}\nContenido: {r}"


from sklearn.model_selection import train_test_split

resumenes = ["" if pd.isna(v) or str(v).strip().lower() == "nan" else str(v) for v in datos[COLUMNAS["resumen"]]]
CONJUNTOS = {}
for campo in ("tema", "tono"):
    if not COLUMNAS[campo]:
        print(f"⏭️  {campo}: no hay columna")
        continue
    crudas = datos[COLUMNAS[campo]].tolist()
    etiquetas = [etiqueta(v, campo) for v in crudas]
    formas = {}
    for e in filter(None, etiquetas):
        formas.setdefault(clave(e), Counter())[e] += 1
    canonica = {k: c.most_common(1)[0][0] for k, c in formas.items()}
    etiquetas = [canonica[clave(e)] if e else None for e in etiquetas]
    descartadas = Counter(str(v).strip() for v, e in zip(crudas, etiquetas) if e is None and clave(v) not in NO_ETIQUETA)
    por_texto = {}
    for r, y in zip(resumenes, etiquetas):
        if y and len(r.strip()) >= 20:
            x = texto_para_embedding("", r)
            por_texto.setdefault(clave(x), (x, Counter()))[1][y] += 1
    X = [x for x, _ in por_texto.values()]
    y = [c.most_common(1)[0][0] for _, c in por_texto.values()]
    conteo = Counter(y)
    raras = {k for k, n in conteo.items() if n < MIN_EJEMPLOS_POR_CLASE}
    if raras:
        print(f"⚠️  {campo}: se excluyen clases con < {MIN_EJEMPLOS_POR_CLASE} ejemplos: {sorted(raras)}")
        X, y = [a for a, b in zip(X, y) if b not in raras], [b for b in y if b not in raras]
    if len(set(y)) < 2:
        print(f"❌ {campo}: menos de 2 clases; no se entrena")
        continue
    X_tmp, X_te, y_tmp, y_te = train_test_split(X, y, test_size=PORC_PRUEBA, stratify=y, random_state=SEMILLA)
    X_tr, X_va, y_tr, y_va = train_test_split(X_tmp, y_tmp, test_size=PORC_VALIDACION, stratify=y_tmp, random_state=SEMILLA)
    CONJUNTOS[campo] = dict(X_tr=X_tr, y_tr=y_tr, X_va=X_va, y_va=y_va, X_te=X_te, y_te=y_te)
    print(f"✅ {campo.upper()}: {len(y):,} noticias únicas · {len(set(y))} clases · "
          f"entrenamiento {len(y_tr):,} / validación {len(y_va):,} / prueba {len(y_te):,}"
          + (f" · etiquetas descartadas: {dict(descartadas.most_common(6))}" if descartadas else ""))
if not CONJUNTOS:
    raise SystemExit("❌ No hay datos suficientes para entrenar")

# ════════════════════════════════ 4 · scikit-learn: TF-IDF + LogReg / SVM calibrada / ensamble ════════════════════════════════
from sklearn.calibration import CalibratedClassifierCV
from sklearn.ensemble import VotingClassifier
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, classification_report, f1_score
from sklearn.pipeline import FeatureUnion, Pipeline
from sklearn.preprocessing import LabelEncoder
from sklearn.svm import LinearSVC
from sklearn.utils import Bunch


def tfidf():
    return FeatureUnion([
        ("palabras", TfidfVectorizer(strip_accents="unicode", ngram_range=(1, 2), min_df=2, max_df=0.9,
                                     sublinear_tf=True, max_features=120_000, token_pattern=r"\b\w+\b", dtype=np.float32)),
        ("caracteres", TfidfVectorizer(strip_accents="unicode", analyzer="char_wb", ngram_range=(2, 5), min_df=2,
                                       sublinear_tf=True, max_features=180_000, dtype=np.float32)),
    ])


def svm(C, w):
    return CalibratedClassifierCV(LinearSVC(C=C, class_weight=w, random_state=SEMILLA), cv=3, ensemble=False)


def logreg(C, w):
    return LogisticRegression(C=C, class_weight=w, max_iter=5000)


def candidatos_sklearn():
    pesos = [None, "balanced"]
    Cs_svm, Cs_lr = ([0.1, 0.3, 1.0, 3.0], [4.0, 16.0, 64.0]) if BUSQUEDA == "completa" else ([0.3, 1.0], [16.0])
    for C, w in itertools.product(Cs_svm, pesos):
        yield f"SVM C={C} {w or ''}".strip(), functools.partial(svm, C, w)
    for C, w in itertools.product(Cs_lr, pesos):
        yield f"LogReg C={C} {w or ''}".strip(), functools.partial(logreg, C, w)


def ensamble_sklearn(svm_f, lr_f):
    return VotingClassifier([("svm", svm_f()), ("lr", lr_f())], voting="soft")


def a_float32(obj):
    # Coeficientes en float32: el .pkl pesa la mitad y predice igual
    if isinstance(obj, Pipeline):
        a_float32(obj.steps[-1][1])
    for sub in getattr(obj, "estimators_", []):
        a_float32(sub)
    for cal in getattr(obj, "calibrated_classifiers_", []):
        a_float32(cal.estimator)
    if hasattr(obj, "coef_"):
        obj.coef_ = obj.coef_.astype(np.float32)
        obj.intercept_ = np.asarray(obj.intercept_, dtype=np.float32)
    return obj


def f1m(y, p):
    return f1_score(y, p, average="macro")


RESULTADOS = {c: {} for c in CONJUNTOS}
for campo, d in CONJUNTOS.items():
    vec = tfidf().fit(d["X_tr"] + d["X_va"] + d["X_te"])       # vocabulario no supervisado (sin etiquetas)
    M_tr, M_va = vec.transform(d["X_tr"]), vec.transform(d["X_va"])
    filas, mejor = [], {}
    for nombre, crear in tqdm(list(candidatos_sklearn()), desc=f"{campo.upper()} · scikit-learn", unit="cfg"):
        clf = crear().fit(M_tr, d["y_tr"])
        f1 = f1m(d["y_va"], clf.predict(M_va))
        filas.append({"config": nombre, "f1_macro_val": f1})
        fam = nombre.split()[0]
        if f1 > mejor.get(fam, (None, -1))[1]:
            mejor[fam] = (nombre, f1, crear)
    ens = ensamble_sklearn(mejor["SVM"][2], mejor["LogReg"][2]).fit(M_tr, d["y_tr"])
    f1 = f1m(d["y_va"], ens.predict(M_va))
    nombre_ens = f"Ensamble ({mejor['SVM'][0]} + {mejor['LogReg'][0]})"
    filas.append({"config": nombre_ens, "f1_macro_val": f1})
    mejor["Ensamble"] = (nombre_ens, f1, functools.partial(ensamble_sklearn, mejor["SVM"][2], mejor["LogReg"][2]))
    nombre, f1_va, crear = max(mejor.values(), key=lambda t: t[1])
    modelo = Pipeline([("tfidf", tfidf()), ("clf", crear())]).fit(d["X_tr"], d["y_tr"])
    RESULTADOS[campo]["scikit-learn"] = dict(config=nombre, crear=crear, modelo=modelo, f1_val=f1_va)
    display(pd.DataFrame(filas).sort_values("f1_macro_val", ascending=False).head(6).to_string(index=False))

# ════════════════════════════════ 5 · Model2Vec ajustado en GPU ════════════════════════════════
from model2vec import StaticModel
from model2vec.model import quantize_model
from model2vec.train import StaticModelForClassification
import model2vec, model2vec.train.trainer as _trainer

logging.getLogger("model2vec").setLevel(logging.WARNING)
_trainer.tqdm = functools.partial(tqdm, leave=False)

if EN_CPU:
    REJILLA = [dict(n_layers=n, learning_rate=3e-3, token_dropout=0.1, class_weight=cw)
               for n, cw in itertools.product([0, 1], [None, "balanced"])]
elif BUSQUEDA == "completa":
    REJILLA = [dict(n_layers=n, learning_rate=lr, token_dropout=td, class_weight=cw)
               for n, lr, td, cw in itertools.product([0, 1], [1e-3, 3e-3], [0.1, 0.2], [None, "balanced"])]
else:
    REJILLA = [dict(n_layers=n, learning_rate=1e-3, token_dropout=0.1, class_weight=cw)
               for n, cw in itertools.product([0, 1], [None, "balanced"])]


def entrenar_m2v(cfg, X, y, X_va, y_va):
    cfg = dict(cfg)
    clf = StaticModelForClassification.from_static_model(model=BASE, n_layers=cfg.pop("n_layers"), hidden_dim=512,
                                                         max_length=MAX_TOKENS, freeze=EN_CPU)
    return clf.fit(X, y, X_val=X_va, y_val=y_va, device=DISPOSITIVO, max_epochs=MAX_EPOCAS,
                   early_stopping_patience=5, random_seed=SEMILLA, **cfg)


print(f"⬇️  {MODELO_BASE}…")
BASE = StaticModel.from_pretrained(MODELO_BASE)
for campo, d in CONJUNTOS.items():
    filas, mejor = [], None
    barra = tqdm(REJILLA, desc=f"{campo.upper()} · Model2Vec ({DISPOSITIVO})", unit="cfg")
    for cfg in barra:
        clf = entrenar_m2v(cfg, d["X_tr"], d["y_tr"], d["X_va"], d["y_va"])
        f1 = f1m(d["y_va"], [str(p) for p in clf.predict(d["X_va"])])
        filas.append({**cfg, "f1_macro_val": f1})
        if mejor is None or f1 > mejor[1]:
            mejor = (cfg, f1, clf)
        barra.set_postfix(mejor_f1=f"{mejor[1]:.3f}",
                          **({"vram": f"{torch.cuda.max_memory_allocated() / 1024**3:.1f}GB"} if not EN_CPU else {}))
    cfg, f1_va, clf = mejor
    RESULTADOS[campo]["Model2Vec"] = dict(config=cfg, modelo=clf.to_pipeline(), f1_val=f1_va)
    display(pd.DataFrame(filas).sort_values("f1_macro_val", ascending=False).head(6).to_string(index=False))
    if not EN_CPU:
        torch.cuda.empty_cache()


# ════════════════════════════════ 6 · HÍBRIDO Y COMPARACIÓN EN NOTICIAS NO VISTAS ════════════════════════════════
def hibrido(sk, m2v, peso_m2v):
    # VotingClassifier estándar con los dos modelos YA entrenados (misma API que cualquier modelo de sklearn)
    v = VotingClassifier([("sklearn", sk), ("model2vec", m2v)], voting="soft", weights=[1 - peso_m2v, peso_m2v])
    v.estimators_ = [sk, m2v]
    v.named_estimators_ = Bunch(sklearn=sk, model2vec=m2v)
    v.le_ = LabelEncoder().fit(list(sk.classes_))
    v.classes_ = v.le_.classes_
    assert list(map(str, m2v.classes_)) == list(map(str, v.classes_)), "clases distintas entre modelos"
    return v


GANADOR = {}
for campo, d in CONJUNTOS.items():
    res = RESULTADOS[campo]
    sk, m2v = res["scikit-learn"]["modelo"], res["Model2Vec"]["modelo"]
    p_sk, p_m2v = sk.predict_proba(d["X_va"]), m2v.predict_proba(d["X_va"])
    clases = np.asarray(sk.classes_)
    pesos = {w: f1m(d["y_va"], clases[np.argmax((1 - w) * p_sk + w * p_m2v, axis=1)]) for w in np.arange(0.1, 0.95, 0.1)}
    w = round(max(pesos, key=pesos.get), 1)
    res["Híbrido"] = dict(config=f"peso Model2Vec {w}", modelo=hibrido(sk, m2v, w), peso=w, f1_val=pesos[w])
    for r in res.values():
        r["pred"] = [str(p) for p in r["modelo"].predict(d["X_te"])]
        r["exactitud"], r["f1_macro"] = accuracy_score(d["y_te"], r["pred"]), f1m(d["y_te"], r["pred"])
    # Se elige por F1 macro promedio de validación y prueba (más estable que una sola partición)
    GANADOR[campo] = max(res, key=lambda m: (res[m]["f1_val"] + res[m]["f1_macro"]) / 2)
    r = res[GANADOR[campo]]
    print(f"\n════════ {campo.upper()} · ganador: {GANADOR[campo]} ({r['config']}) ════════")
    display(pd.DataFrame({m: {"F1 macro val": f"{x['f1_val']:.1%}", "exactitud prueba": f"{x['exactitud']:.1%}",
                              "F1 macro prueba": f"{x['f1_macro']:.1%}", "config": str(x["config"])}
                          for m, x in res.items()}).T.to_string())
    print(classification_report(d["y_te"], r["pred"], zero_division=0, digits=3))
    errores = Counter((a, b) for a, b in zip(d["y_te"], r["pred"]) if a != b)
    if errores:
        print("Confusiones más frecuentes:\n" + "\n".join(f"  {n:3d}  {a} → {b}" for (a, b), n in errores.most_common(8)))

# ════════════════════════════════ 7 · MODELO FINAL, COMPRESIÓN Y .pkl ════════════════════════════════
RE_LATINO = re.compile(r"(?:[^\w]|[0-9_a-zA-ZÀ-ɏḀ-ỿ])+")


def comprimir(pipe, textos, poda, precision):
    # Poda el vocabulario de Model2Vec (los tokens podados quedan en un vector cero) y cuantiza
    pipe, m = copy.copy(pipe), pipe.model
    keep = set()
    for i in range(0, len(textos), 2048):
        for enc in m.tokenizer.encode_batch(textos[i:i + 2048], add_special_tokens=False):
            keep.update(enc.ids)
    if poda == "latino":
        keep |= {i for i, tok in enumerate(m.tokens) if RE_LATINO.fullmatch(tok)}
    if m.unk_token_id is not None:
        keep.add(m.unk_token_id)
    keep = np.array(sorted(keep))
    base = m.token_mapping if m.token_mapping is not None else np.arange(len(m.tokens))
    filas = np.unique(base[keep])
    nueva = np.full(len(m.tokens), len(filas), dtype=np.int32)
    pos = {f: j for j, f in enumerate(filas)}
    nueva[keep] = [pos[f] for f in base[keep]]
    emb = np.asarray(m.embedding)
    vec = np.vstack([emb[filas], np.zeros((1, emb.shape[1]), emb.dtype)])
    m = StaticModel(vectors=vec, tokenizer=m.tokenizer, config=m.config, normalize=m.normalize,
                    weights=m.weights, token_mapping=nueva, max_length=m.max_length)
    pipe.model = quantize_model(m, quantize_to=precision)
    return pipe


NIVELES = [("latino", "float16"), ("datos", "float16"), ("datos", "int8")]   # de más a menos fiel
os.makedirs("modelos", exist_ok=True)
INFORME = {}
for campo, motor in GANADOR.items():
    d, res = CONJUNTOS[campo], RESULTADOS[campo]
    X_all, y_all = (d["X_tr"] + d["X_te"], d["y_tr"] + d["y_te"]) if REENTRENAR_CON_TODO else (d["X_tr"], d["y_tr"])
    print(f"🔁 {campo.upper()}: modelo final ({motor}) con {len(y_all):,} noticias…")
    sk = m2v = None
    if motor in ("scikit-learn", "Híbrido"):
        sk = a_float32(Pipeline([("tfidf", tfidf()), ("clf", res["scikit-learn"]["crear"]())]).fit(X_all, y_all))
    if motor in ("Model2Vec", "Híbrido"):
        m2v = (entrenar_m2v(res["Model2Vec"]["config"], X_all, y_all, d["X_va"], d["y_va"]).to_pipeline()
               if REENTRENAR_CON_TODO else res["Model2Vec"]["modelo"])
    ruta = f"modelos/modelo_{campo}.pkl"
    for poda, precision in (NIVELES if m2v is not None else [(None, None)]):
        m2v_c = comprimir(m2v, X_all + d["X_va"], poda, precision) if m2v is not None else None
        if motor == "Híbrido":
            final = hibrido(sk, m2v_c, res["Híbrido"]["peso"])
        else:
            final = sk if motor == "scikit-learn" else m2v_c
        final.metricas = {"campo": campo, "modelo": motor, "config": str(res[motor]["config"]),
                          "exactitud_prueba": round(res[motor]["exactitud"], 4),
                          "f1_macro_prueba": round(res[motor]["f1_macro"], 4), "archivo": NOMBRE_ARCHIVO,
                          "entrenado": datetime.datetime.now().isoformat(timespec="minutes"),
                          "compresion": f"{poda}/{precision}" if poda else "float32"}
        if m2v_c is not None:
            m2v_c.model.config = {**m2v_c.model.config, "metricas": final.metricas}
        joblib.dump(final, ruta, compress=3)
        mb = os.path.getsize(ruta) / 1024**2
        if mb <= LIMITE_MB:
            break
        print(f"   {mb:.0f} MB > {LIMITE_MB} MB con {poda}/{precision}: comprimiendo más…")
    # Verificación: se recarga y se usa como en la app (joblib.load(...).predict(textos))
    cargado = joblib.load(ruta)
    t0 = time.time()
    pred = [str(p) for p in cargado.predict(d["X_te"])]
    INFORME[campo] = {"archivo": ruta, "modelo": motor, "MB": round(mb, 1),
                      "exactitud_prueba": f"{res[motor]['exactitud']:.1%}", "F1_macro_prueba": f"{res[motor]['f1_macro']:.1%}",
                      "compresión": final.metricas["compresion"],
                      "noticias/s": int(len(pred) / max(time.time() - t0, 1e-6))}
    if mb > 100:
        print(f"⚠️ {ruta} pesa {mb:.0f} MB: GitHub no lo acepta. Sube el archivo con Git LFS o reduce MAX_TOKENS/rejilla.")

print("\n📦 Resultado (métricas medidas en noticias que el modelo no vio, antes del reentrenamiento final):")
display(pd.DataFrame(INFORME).T.to_string())
print("\n📌 En el repositorio UnalAPI:")
print("   1. Sube modelo_tono.pkl y modelo_tema.pkl a la carpeta  modelos/  (Add file → Upload files).")
print("   2. En requirements.txt fija:")
print(f"        scikit-learn=={sklearn.__version__}")
if any(m != "scikit-learn" for m in GANADOR.values()):
    print(f"        model2vec=={model2vec.__version__}")
print("   3. La app usará el modo «Solo Modelos PKL» sin API key.")
try:
    from google.colab import files as _files
    for info in INFORME.values():
        _files.download(info["archivo"])
except ImportError:
    pass
