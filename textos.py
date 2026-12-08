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


class _UnionFind:
    def __init__(self, n):
        self.padre = list(range(n))

    def buscar(self, x):
        while self.padre[x] != x:
            self.padre[x] = self.padre[self.padre[x]]
            x = self.padre[x]
        return x

    def unir(self, a, b):
        ra, rb = self.buscar(a), self.buscar(b)
        if ra != rb:
            self.padre[max(ra, rb)] = min(ra, rb)


# Umbrales por campo. "fuerte" = es la misma noticia (se une de forma transitiva);
# "similar" = noticias parecidas (se unen si al menos la mitad de los pares son similares).
_CAMPOS_AGRUPACION = {
    "titulo":  dict(min_len=20, min_prefijo=None, sim=0.82, fuerte=0.93),
    "resumen": dict(min_len=40, min_prefijo=80,   sim=0.75, fuerte=0.90),
    "texto":   dict(min_len=40, min_prefijo=80,   sim=0.80, fuerte=0.93),
}


def agrupar_noticias_similares(titulos, resumenes, textos) -> list:
    """
    Agrupa noticias iguales o similares por Título, Resumen - Aclaracion o texto (extracto UNAL)
    para que todo el grupo reciba el mismo tono y el mismo tema.

    Dos niveles de enlace:
      * Fuerte (misma noticia): texto normalizado idéntico, un resumen que es el inicio de otro
        (resumen truncado en otro medio) o similitud muy alta. Se une de forma transitiva
        (si A=B y B=C, entonces A, B y C van juntas aunque A y C se parezcan menos).
      * Similar: similitud alta de título o resumen. Los grupos fuertes se fusionan con enlace
        promedio: solo si al menos la mitad de los pares entre ellos son similares, para no
        encadenar noticias distintas.
    """
    n = len(resumenes)
    if n <= 1:
        return list(range(n))

    import bisect
    import numpy as np
    from scipy import sparse
    from sklearn.feature_extraction.text import TfidfVectorizer

    uf = _UnionFind(n)
    filas, cols = [], []

    def _enlazar_campo(valores, min_len, min_prefijo, sim, fuerte):
        norms = [_norm_agrupacion(v) for v in valores]

        # 1) Idénticos → misma noticia
        vistos = {}
        for idx, val in enumerate(norms):
            if len(val) >= min_len:
                if val in vistos:
                    uf.unir(vistos[val], idx)
                else:
                    vistos[val] = idx

        # 2) Un texto es el inicio de otro (resumen recortado) → misma noticia
        if min_prefijo:
            orden = sorted((v, i) for i, v in enumerate(norms) if len(v) >= min_prefijo)
            claves = [v for v, _ in orden]
            for v, i in orden:
                pos = bisect.bisect_right(claves, v)
                while pos < len(claves) and claves[pos].startswith(v):
                    uf.unir(i, orden[pos][1])
                    pos += 1

        # 3) Similitud de caracteres (tolera tildes, erratas, palabras cambiadas)
        activos = [idx for idx, val in enumerate(norms) if len(val) >= min_len]
        if len(activos) >= 2:
            sub = [norms[idx] for idx in activos]
            mat = TfidfVectorizer(
                analyzer="char_wb", ngram_range=(3, 5), min_df=1, dtype=np.float32
            ).fit_transform(sub)
            sims = (mat @ mat.T).tocoo()
            idx_arr = np.array(activos)
            mask = (sims.data >= sim) & (sims.row != sims.col)
            a, b, s = idx_arr[sims.row[mask]], idx_arr[sims.col[mask]], sims.data[mask]
            filas.extend(a.tolist())
            cols.extend(b.tolist())
            for x, y in zip(a[s >= fuerte].tolist(), b[s >= fuerte].tolist()):
                uf.unir(x, y)

    titulos_limpios = [normalize_title_for_comparison(t) if isinstance(t, str) else t for t in titulos]
    _enlazar_campo(titulos_limpios, **_CAMPOS_AGRUPACION["titulo"])
    _enlazar_campo(resumenes, **_CAMPOS_AGRUPACION["resumen"])
    _enlazar_campo(textos, **_CAMPOS_AGRUPACION["texto"])

    # Componentes fuertes
    raices = [uf.buscar(i) for i in range(n)]
    ids = {r: k for k, r in enumerate(dict.fromkeys(raices))}
    comp = np.array([ids[r] for r in raices])
    k = len(ids)
    if k <= 1 or not filas:
        return [int(c) for c in comp]

    # Fusión de componentes por enlace promedio sobre los pares "similares"
    enlace = sparse.coo_matrix((np.ones(len(filas), dtype=np.float32), (filas, cols)), shape=(n, n)).tocsr()
    enlace.data[:] = 1.0
    enlace = enlace.maximum(enlace.T)
    M = sparse.csr_matrix((np.ones(n, dtype=np.float32), (np.arange(n), comp)), shape=(n, k))
    cruzados = (M.T @ enlace @ M).toarray()
    tam = np.bincount(comp, minlength=k).astype(np.float32)

    # Solo vale la pena revisar componentes que tienen algún enlace con otro
    candidatos = np.where((cruzados - np.diag(np.diag(cruzados))).sum(axis=1) > 0)[0]
    if len(candidatos) < 2:
        return [int(c) for c in comp]

    from sklearn.cluster import AgglomerativeClustering
    sub_cruz = cruzados[np.ix_(candidatos, candidatos)]
    sub_tam = tam[candidatos]
    pesos = np.outer(sub_tam, sub_tam)
    dist = 1.0 - sub_cruz / pesos
    np.fill_diagonal(dist, 0.0)
    dist = np.clip(dist, 0.0, 1.0)
    etiquetas = AgglomerativeClustering(
        n_clusters=None, metric="precomputed", linkage="average", distance_threshold=0.5
    ).fit_predict(dist)

    final = {c: c for c in range(k)}
    representante = {}
    for c, e in zip(candidatos.tolist(), etiquetas.tolist()):
        representante.setdefault(e, c)
        final[c] = representante[e]
    remap = {v: j for j, v in enumerate(dict.fromkeys(final[c] for c in comp.tolist()))}
    return [remap[final[c]] for c in comp.tolist()]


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

