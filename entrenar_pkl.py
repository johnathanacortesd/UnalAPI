"""
Entrena modelos .pkl de TEMA y TONO con los informes ya clasificados (gratis, sin API, sin GPU).

Idea: los informes que la app ya generó con GPT (columnas "Tema IA" / "Tono IA") —idealmente
revisados por el equipo— son datos etiquetados. Con unos cientos de noticias por tema, un
clasificador TF-IDF + regresión logística reproduce esas decisiones con buena precisión, corre en
milisegundos y se carga en la app con el modo "Solo Modelos PKL".

Uso:
    python entrenar_pkl.py informes/*.xlsx                 # entrena tema y tono
    python entrenar_pkl.py informes/*.xlsx --solo tema
    python entrenar_pkl.py informes/*.xlsx --col-tema "Tema" --col-tono "Tono"   # columnas revisadas

Genera modelo_tema.pkl y modelo_tono.pkl y muestra la precisión por validación cruzada.
Solo usa scikit-learn (ya está en requirements.txt).
"""
import argparse
import sys
from pathlib import Path
from typing import List, Tuple

import joblib
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import classification_report
from sklearn.model_selection import StratifiedKFold, cross_val_predict
from sklearn.pipeline import FeatureUnion, Pipeline
from sklearn.feature_extraction.text import TfidfVectorizer

from palabras_clave import normalizar
from textos import texto_para_embedding

TEMAS_VALIDOS = None  # se cargan perezosamente para no exigir openai al importar


def _temas_validos():
    global TEMAS_VALIDOS
    if TEMAS_VALIDOS is None:
        from clasificador import NOMBRES_TEMAS
        TEMAS_VALIDOS = set(NOMBRES_TEMAS)
    return TEMAS_VALIDOS


TONOS_VALIDOS = {"Positivo", "Negativo", "Neutro"}
COLS_TITULO = ("título", "titulo", "title")
COLS_RESUMEN = ("resumen - aclaracion", "resumen - aclaración", "resumen", "cuerpo", "contenido")


def _buscar(cols, candidatos):
    norm = {normalizar(c): c for c in cols}
    for c in candidatos:
        if normalizar(c) in norm:
            return norm[normalizar(c)]
    return None


def cargar(archivos: List[str], col_label: str, validos) -> Tuple[List[str], List[str]]:
    textos, etiquetas, vistos = [], [], set()
    for a in archivos:
        hojas = pd.read_excel(a, sheet_name=None)
        for nombre, df in hojas.items():
            ct, cr = _buscar(df.columns, COLS_TITULO), _buscar(df.columns, COLS_RESUMEN)
            cl = _buscar(df.columns, (col_label,))
            if not (ct and cr and cl):
                continue
            for t, r, y in zip(df[ct].fillna(""), df[cr].fillna(""), df[cl].fillna("")):
                y = str(y).strip()
                if y not in validos:
                    continue
                txt = texto_para_embedding(t, r)
                clave = normalizar(txt)
                if clave in vistos:          # evita que duplicados inflen la validación
                    continue
                vistos.add(clave)
                textos.append(txt)
                etiquetas.append(y)
    return textos, etiquetas


def construir_pipeline() -> Pipeline:
    # Solo componentes estándar de sklearn: el .pkl se carga en la app sin código extra.
    return Pipeline([
        ("tfidf", FeatureUnion([
            ("palabras", TfidfVectorizer(lowercase=True, strip_accents="unicode", ngram_range=(1, 2),
                                         min_df=2, max_df=0.9, sublinear_tf=True, max_features=200_000)),
            ("caracteres", TfidfVectorizer(lowercase=True, strip_accents="unicode", analyzer="char_wb",
                                           ngram_range=(3, 5), min_df=2, sublinear_tf=True, max_features=300_000)),
        ])),
        ("clf", LogisticRegression(C=8.0, class_weight="balanced", max_iter=3000)),
    ])


def entrenar(archivos, col, validos, salida, folds=5) -> float:
    X, y = cargar(archivos, col, validos)
    if len(X) < 20:
        print(f"[{col}] solo {len(X)} noticias etiquetadas: se necesitan más datos.")
        return 0.0
    conteo = pd.Series(y).value_counts()
    print(f"\n[{col}] {len(X)} noticias únicas, {len(conteo)} clases\n{conteo.to_string()}")
    pipe = construir_pipeline()
    k = min(folds, int(conteo.min())) if conteo.min() >= 2 else 0
    acc = 0.0
    if k >= 2:
        pred = cross_val_predict(pipe, X, y, cv=StratifiedKFold(k, shuffle=True, random_state=0))
        acc = float((pd.Series(pred) == pd.Series(y)).mean())
        print(f"\nValidación cruzada ({k} pliegues) — exactitud {acc:.1%}")
        print(classification_report(y, pred, zero_division=0))
    else:
        print("Alguna clase tiene una sola noticia: se omite la validación cruzada.")
    pipe.fit(X, y)
    joblib.dump(pipe, salida)
    print(f"Guardado: {salida}")
    return acc


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("archivos", nargs="+", help="Informes .xlsx con columnas de título, resumen y etiqueta")
    ap.add_argument("--col-tema", default="Tema IA")
    ap.add_argument("--col-tono", default="Tono IA")
    ap.add_argument("--solo", choices=("tema", "tono"))
    ap.add_argument("--salida-tema", default="modelo_tema.pkl")
    ap.add_argument("--salida-tono", default="modelo_tono.pkl")
    a = ap.parse_args(argv)
    archivos = [f for f in a.archivos if Path(f).suffix.lower() == ".xlsx"]
    if not archivos:
        sys.exit("No se recibieron archivos .xlsx")
    if a.solo in (None, "tema"):
        entrenar(archivos, a.col_tema, _temas_validos(), a.salida_tema)
    if a.solo in (None, "tono"):
        entrenar(archivos, a.col_tono, TONOS_VALIDOS, a.salida_tono)


if __name__ == "__main__":
    main()
