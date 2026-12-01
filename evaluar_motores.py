"""
Mide qué tan bien coincide cada motor gratuito con una clasificación de referencia
(p. ej. informes revisados por el equipo o clasificados antes con GPT).

Uso:
    python evaluar_motores.py informe_revisado.xlsx                       # palabras clave
    python evaluar_motores.py informe_revisado.xlsx --motor ollama --modelo qwen3.5:9b --max 300
    python evaluar_motores.py informe_revisado.xlsx --motor pkl --pkl modelo_tema.pkl
    python evaluar_motores.py informe_revisado.xlsx --campo tono --col "Tono IA"

Importante: para evaluar un .pkl usa un informe DISTINTO a los usados para entrenarlo.
"""
import argparse
import asyncio
from collections import Counter

import joblib
import pandas as pd

from clasificador import NOMBRES_TEMAS
from clasificador_local import ClasificadorLocal
from entrenar_pkl import COLS_RESUMEN, COLS_TITULO, _buscar
from textos import texto_para_embedding


def cargar(archivo, col, validos, maximo):
    filas = []
    for df in pd.read_excel(archivo, sheet_name=None).values():
        ct, cr, cl = _buscar(df.columns, COLS_TITULO), _buscar(df.columns, COLS_RESUMEN), _buscar(df.columns, (col,))
        if ct and cr and cl:
            filas += [(str(t), str(r), str(y).strip()) for t, r, y in
                      zip(df[ct].fillna(""), df[cr].fillna(""), df[cl].fillna("")) if str(y).strip() in validos]
    return filas[:maximo] if maximo else filas


async def predecir(a, titulos, resumenes):
    if a.motor == "pkl":
        pred = joblib.load(a.pkl).predict([texto_para_embedding(t, r) for t, r in zip(titulos, resumenes)])
        return [str(p) for p in pred]
    clf = ClasificadorLocal(a.marca, ["UNAL"], motor=a.motor, modelo=a.modelo, url=a.url, concurrencia=a.concurrencia)
    try:
        print("Motor:", await clf.verificar())
        prog = lambda h, n: print(f"\r{h}/{n}", end="", flush=True)  # noqa: E731
        f = clf.clasificar_temas if a.campo == "tema" else clf.clasificar_tonos
        res = await f(titulos, resumenes, prog)
        print()
        return res
    finally:
        await clf.cerrar()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("archivo")
    ap.add_argument("--campo", choices=("tema", "tono"), default="tema")
    ap.add_argument("--col", help="columna de referencia (por defecto 'Tema IA' / 'Tono IA')")
    ap.add_argument("--motor", choices=("palabras", "ollama", "pkl"), default="palabras")
    ap.add_argument("--modelo", help="modelo de Ollama (p. ej. qwen3.5:9b)")
    ap.add_argument("--url", default="http://localhost:11434")
    ap.add_argument("--pkl")
    ap.add_argument("--marca", default="Universidad Nacional de Colombia")
    ap.add_argument("--concurrencia", type=int, default=2)
    ap.add_argument("--max", type=int, default=0, help="evaluar solo las primeras N noticias")
    a = ap.parse_args()
    col = a.col or ("Tema IA" if a.campo == "tema" else "Tono IA")
    validos = set(NOMBRES_TEMAS) if a.campo == "tema" else {"Positivo", "Negativo", "Neutro"}
    filas = cargar(a.archivo, col, validos, a.max)
    if not filas:
        raise SystemExit(f"No se encontraron filas con columnas título/resumen/{col}")
    titulos, resumenes, ref = zip(*filas)
    pred = asyncio.run(predecir(a, list(titulos), list(resumenes)))
    aciertos = sum(p == y for p, y in zip(pred, ref))
    print(f"\nExactitud ({a.motor}, {a.campo}): {aciertos}/{len(ref)} = {aciertos / len(ref):.1%}")
    errores = Counter((y, p) for p, y in zip(pred, ref) if p != y)
    print("\nConfusiones más frecuentes (referencia → predicción):")
    for (y, p), n in errores.most_common(12):
        print(f"  {n:4d}  {y}  →  {p}")


if __name__ == "__main__":
    main()
