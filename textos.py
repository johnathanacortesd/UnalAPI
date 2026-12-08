"""Utilidades de texto sin dependencias de Streamlit (se pueden probar de forma aislada)."""
import re


def normalize_title_for_comparison(title) -> str:
    """
    Normaliza un título para detectar duplicados.

    Solo descarta el sufijo del medio cuando es corto ("Título | El Tiempo", "Título - Semana"),
    pero conserva el título completo. La versión anterior se quedaba con lo que había ANTES del
    primer ":" o "-" (incluso en "Covid-19"), de modo que "Universidad Nacional: abre becas" y
    "Universidad Nacional: estudiantes bloquean la entrada" quedaban iguales y se trataban como
    la misma noticia (falsos duplicados y tono/tema propagado a noticias distintas).
    """
    if not isinstance(title, str):
        return ""
    partes = re.split(r"\s+[|–—-]\s+", title.strip())
    if len(partes) > 1 and len(partes[-1].split()) <= 4:
        partes = partes[:-1]
    return re.sub(r"\W+", " ", " ".join(partes)).lower().strip()


def texto_para_embedding(titulo, resumen, max_len=2200) -> str:
    """
    Texto de entrada para los modelos PKL (y para entrenarlos con entrenar_pkl.py).
    Da más peso al resumen (Resumen - Aclaracion), que contiene el contenido sustancial.
    Título: hasta 200 caracteres. Resumen: hasta 2000 caracteres, repetido una vez.
    """
    t = str(titulo or "").strip()[:200]
    r = str(resumen or "").strip()[:2000]
    return f"Título: {t}\nResumen: {r}\nContenido: {r}"


_ORACIONES_RE = re.compile(r"(?<=[.!?¿¡])\s+|\n+")

_ALIAS_UNAL_FUERTES = (
    re.compile(
        r"\bUniversidad\s+Nacional\b(?!\s+(?:Abierta|Aut[oó]noma|Experimental|Mayor|Federico|Tecnol[oó]gica|del\b|de\s+(?!Colombia\b)\w))",
        re.I,
    ),
    re.compile(r"\bUNAL\b", re.I),
    re.compile(r"\bU\.\s?Nacional\b|\bU\s+Nacional\b", re.I),
    re.compile(r"\b(?:la|de\s+la|a\s+la|en\s+la)\s+Nacho\b", re.I),
    re.compile(r"\b[Ll]a\s+Nacional\b(?!\s+de\s+(?!Colombia\b)\w)"),
    re.compile(r"\bHospital\s+Universitario\s+Nacional\b|\bHUN\b"),
    re.compile(r"\bUN\s?Radio\b|\bUN\s?Peri[oó]dico\b|\bUnimedios\b|\bUNAL\s?TV\b", re.I),
)
_ALIAS_UNAL_LA_UN = re.compile(r"\b[Ll]a\s+UN\b(?!\s*[-–]?\s*Habitat)")
_ALIAS_UNAL_CONTEXTUALES = (
    re.compile(r"\bCiudad\s+Universitaria\b", re.I),
    re.compile(
        r"\bsede\s+(?:Bogot[aá]|Medell[ií]n|Manizales|Palmira|La\s+Paz|Amazon[ií]a|Orinoqu[ií]a|Caribe|Tumaco)\b",
        re.I,
    ),
)


def extraer_texto_unal(resumen) -> str:
    """
    Extrae de `Resumen - Aclaracion` las oraciones que mencionan a la
    Universidad Nacional de Colombia, UNAL o sus alias/sedes/medios.
    Devuelve las oraciones unidas por ' | ', o '' si no hay mención explícita.
    """
    if not isinstance(resumen, str):
        resumen = "" if resumen is None else str(resumen)
    txt = resumen.strip()
    if not txt:
        return ""
    letras = sum(c.isalpha() for c in txt)
    mayus = sum(c.isupper() for c in txt) > 0.6 * max(1, letras)
    patrones = list(_ALIAS_UNAL_FUERTES) + list(_ALIAS_UNAL_CONTEXTUALES)
    if not mayus:
        patrones.append(_ALIAS_UNAL_LA_UN)

    frases = []
    for f in _ORACIONES_RE.split(txt):
        f = f.strip()
        if f and any(rx.search(f) for rx in patrones):
            frases.append(f)
    return " | ".join(frases)


def _norm_agrupacion(texto) -> str:
    try:
        from unidecode import unidecode
        t = unidecode(str(texto or "")).lower()
    except ImportError:
        t = str(texto or "").lower()
    t = re.sub(r"https?://\S+|www\.\S+", " ", t)
    t = re.sub(r"[^a-z0-9ñ ]+", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def agrupar_noticias_similares(titulos, resumenes, textos) -> list:
    """
    Agrupa noticias iguales o muy similares (mismo/similar Título, Resumen - Aclaracion o texto)
    con enlace completo (complete linkage) para garantizar que todas las noticias del grupo
    sean equivalentes sin mezclar noticias distintas.
    """
    n = len(resumenes)
    if n <= 1:
        return list(range(n))

    import numpy as np
    from sklearn.cluster import AgglomerativeClustering
    from sklearn.feature_extraction.text import TfidfVectorizer

    enlace = np.zeros((n, n), dtype=bool)

    def _enlazar_campo(valores, min_len_exacto: int, min_len_sim: int, umbral_sim: float):
        norms = [_norm_agrupacion(v) for v in valores]
        vistos = {}
        for idx, val in enumerate(norms):
            if len(val) >= min_len_exacto:
                if val in vistos:
                    enlace[vistos[val], idx] = True
                    enlace[idx, vistos[val]] = True
                else:
                    vistos[val] = idx

        activos = [idx for idx, val in enumerate(norms) if len(val) >= min_len_sim]
        if len(activos) >= 2:
            sub = [norms[idx] for idx in activos]
            mat = TfidfVectorizer(
                analyzer="char_wb", ngram_range=(3, 5), min_df=1, dtype=np.float32
            ).fit_transform(sub)
            sim = (mat @ mat.T).toarray()
            pares = np.argwhere(sim >= umbral_sim)
            idx_arr = np.array(activos)
            a = idx_arr[pares[:, 0]]
            b = idx_arr[pares[:, 1]]
            enlace[a, b] = True

    _enlazar_campo(titulos, min_len_exacto=20, min_len_sim=20, umbral_sim=0.86)
    _enlazar_campo(resumenes, min_len_exacto=30, min_len_sim=40, umbral_sim=0.78)
    _enlazar_campo(textos, min_len_exacto=30, min_len_sim=40, umbral_sim=0.82)

    np.fill_diagonal(enlace, True)
    dist = np.where(enlace, 0.0, 1.0).astype(np.float32)
    grupos = AgglomerativeClustering(
        n_clusters=None, metric="precomputed", linkage="complete", distance_threshold=0.5
    ).fit_predict(dist)
    return [int(g) for g in grupos]


def unificar_por_grupo(valores, grupos, scores=None, clases=None) -> list:
    """
    Asigna la misma etiqueta a todos los miembros de cada grupo.
    Si hay matriz de scores (decision_function / predict_proba), promedia los scores del grupo;
    si no, usa votación mayoritaria.
    """
    if not valores or not grupos or len(valores) != len(grupos):
        return list(valores)

    from collections import Counter, defaultdict

    miembros = defaultdict(list)
    for i, g in enumerate(grupos):
        miembros[g].append(i)

    resultado = list(valores)
    if scores is not None and clases is not None:
        import numpy as np
        arr = np.asarray(scores)
        for idxs in miembros.values():
            if len(idxs) <= 1:
                continue
            sub = arr[idxs]
            if arr.ndim == 1:
                elegida = str(clases[1] if float(sub.mean()) > 0 else clases[0])
            else:
                elegida = str(clases[int(np.argmax(sub.mean(axis=0)))])
            for i in idxs:
                resultado[i] = elegida
        return resultado

    for idxs in miembros.values():
        if len(idxs) <= 1:
            continue
        elegida = Counter(valores[i] for i in idxs).most_common(1)[0][0]
        for i in idxs:
            resultado[i] = elegida
    return resultado

