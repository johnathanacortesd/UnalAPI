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
    # Comienzo del Resumen - Aclaracion: si empieza igual o casi igual, es la misma noticia
    "inicio":  dict(min_len=90, min_prefijo=None, sim=0.80, fuerte=0.88),
}
_LARGO_INICIO = 220     # caracteres del comienzo del resumen que se comparan
_LARGO_MAX_SIM = 900    # para la similitud basta con el primer tramo del texto (más rápido)


def _inicio_resumen(texto) -> str:
    t = _norm_agrupacion(texto)
    if len(t) <= _LARGO_INICIO:
        return t
    corte = t.rfind(" ", 0, _LARGO_INICIO)
    return t[: corte if corte > 0 else _LARGO_INICIO]


_STOP_TITULO = set("""
a al ante bajo con contra de del desde durante e el en entre es esta este esto estos estas fue ha han hasta
la las le les lo los mas o para pero por que se segun sin sobre su sus tras un una uno unos unas y ya
como cual cuando donde muy no si ser son sera seria habria habia hay tiene tienen nuevo nueva
""".split())
_RX_ALIAS_TITULO = re.compile(
    r"\b(?:universidad nacional(?: de colombia)?|unal|u nacional|la nacho|hospital universitario nacional|un radio|unimedios)\b"
)


def _tokens_titulo(titulo) -> frozenset:
    """Palabras clave del título: sin el sufijo del medio, sin alias de la UNAL ni palabras vacías,
    recortadas a 4 letras para que falso/falsedad o bloquean/bloqueo coincidan."""
    t = _norm_agrupacion(normalize_title_for_comparison(titulo) if isinstance(titulo, str) else titulo)
    t = _RX_ALIAS_TITULO.sub(" ", t)
    return frozenset(w[:4] for w in t.split() if w not in _STOP_TITULO and (len(w) > 2 or w.isdigit()))


def _enlaces_por_palabras(conjuntos, min_tokens=3, sim=0.75, fuerte=1.0, min_fuerte=4):
    """Pares de títulos que comparten la mayoría de sus palabras clave (coeficiente de solapamiento)."""
    import numpy as np
    from scipy import sparse
    vocab = {}
    filas, cols = [], []
    for i, c in enumerate(conjuntos):
        if len(c) >= min_tokens:
            for w in c:
                filas.append(i)
                cols.append(vocab.setdefault(w, len(vocab)))
    if not vocab:
        return [], []
    n = len(conjuntos)
    B = sparse.csr_matrix((np.ones(len(filas), dtype=np.float32), (filas, cols)), shape=(n, len(vocab)))
    inter = (B @ B.T).tocoo()
    tam = np.asarray(B.sum(axis=1)).ravel()
    m = inter.row != inter.col
    r, c, v = inter.row[m], inter.col[m], inter.data[m]
    menor = np.minimum(tam[r], tam[c])
    coef = v / np.maximum(menor, 1)
    similares = coef >= sim
    fuertes = (coef >= fuerte) & (menor >= min_fuerte)
    return (list(zip(r[similares].tolist(), c[similares].tolist())),
            list(zip(r[fuertes].tolist(), c[fuertes].tolist())))


def agrupar_noticias_similares(titulos, resumenes, textos) -> list:
    """
    Agrupa noticias iguales o similares por Título, Resumen - Aclaracion o texto (extracto UNAL)
    para que todo el grupo reciba el mismo tono y el mismo tema.

    Dos niveles de enlace:
      * Fuerte (misma noticia): texto normalizado idéntico, un resumen que es el inicio de otro
        (resumen truncado en otro medio), resúmenes que EMPIEZAN igual o casi igual
        (primeros ~220 caracteres) o similitud muy alta. Se une de forma transitiva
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
            sub = [norms[idx][:_LARGO_MAX_SIM] for idx in activos]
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

    sim_tit, fuertes_tit = _enlaces_por_palabras([_tokens_titulo(t) for t in titulos])
    for a, b in sim_tit:
        filas.append(a)
        cols.append(b)
    for a, b in fuertes_tit:
        uf.unir(a, b)

    titulos_limpios = [normalize_title_for_comparison(t) if isinstance(t, str) else t for t in titulos]
    _enlazar_campo(titulos_limpios, **_CAMPOS_AGRUPACION["titulo"])
    _enlazar_campo(resumenes, **_CAMPOS_AGRUPACION["resumen"])
    _enlazar_campo(textos, **_CAMPOS_AGRUPACION["texto"])
    _enlazar_campo([_inicio_resumen(r) for r in resumenes], **_CAMPOS_AGRUPACION["inicio"])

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



# ──────────────────────────────────────────────────────────────────────────────
# Tono: Negativo solo cuando la noticia critica o afecta a la Universidad
# ──────────────────────────────────────────────────────────────────────────────
_UNAL_N = r"(?:universidad nacional(?: de colombia)?|unal|u\.? ?nacional|la nacional|la nacho|ciudad universitaria|hospital universitario nacional)"

# La UNAL es quien actúa: denuncia, aclara, desmiente, informa, verifica…
_RX_UNAL_ACTOR = re.compile(
    _UNAL_N + r"(?:,[^,]{0,80},)?\s+(?:\w+\s+){0,3}?"
    r"(?:denunci\w+|alert\w+|advirti\w+|aclar\w+|desminti\w+|desmient\w+|rechaz\w+|confirm\w+|"
    r"inform\w+|certific\w+|verific\w+|nego|niega|negado|precis\w+|interpus\w+|instaur\w+|radic\w+|"
    r"present\w+ (?:una |la )?denuncia|solicit\w+|pidi\w+|pide|exigi\w+|exige|respondi\w+|responde|"
    r"comunic\w+|emiti\w+|se pronunci\w+|condeno|condena|lament\w+|anunci\w+|explic\w+|indic\w+|senal\w+|"
    r"public\w+|revel\w+|reporto|reporta|demand\w+ a|acudi\w+ a la fiscalia)"
)
# La UNAL es fuente, autora del dato, o la institución que expidió el título de alguien
_RX_UNAL_FUENTE = re.compile(
    r"(?:segun|de acuerdo con|conforme a|por parte de|denunciad[oa]s? por|confirmad[oa]s? por|"
    r"verificad[oa]s? por|informad[oa]s? por|advertid[oa]s? por)\s+(?:la |el )?" + _UNAL_N
    + r"|(?:estudio|investigacion|investigador\w*|experto\w*|profesor\w*|docente\w*|academic\w*|analisis|"
    r"informe|encuesta|observatorio|grupo de investigacion|egresad\w*|graduad\w*|titulo\w*|diploma\w*|"
    r"certificado\w*|cartón|carton)\s+(?:\w+\s+){0,3}?(?:de|en|por)\s+(?:la |el )?" + _UNAL_N
)
# Señales de que la crítica o el problema SÍ es contra/de la Universidad
_RX_CRITICA_UNAL = re.compile(
    r"(?:denunci\w*|critic\w*|acus\w*|demand\w*|sancion\w*|investig\w*|reproch\w*|cuestion\w*|ataque\w*|"
    r"queja\w*|senalamiento\w*|tutela\w*|multa\w*|rechazo)\s+(?:\w+\s+){0,4}?(?:contra|a|hacia|de|sobre)\s+(?:la |el )?" + _UNAL_N
    + r"|" + _UNAL_N + r"\s+(?:\w+\s+){0,2}?(?:es|fue|ha sido|esta siendo|seria|sera|resulto)\s+"
    r"(?:investigad|sancionad|demandad|criticad|denunciad|cuestionad|senalad|acusad|multad|condenad|intervenid)"
    r"|(?:crisis|deficit|desfinanci\w*|paro|bloqueo\w*|protesta\w*|tropel\w*|disturbio\w*|encapuchad\w*|"
    r"escandalo\w*|irregularidad\w*|corrupcion|acoso|abuso\w*|plagio|negligencia|incumplimiento\w*|"
    r"falla\w*|cierre|hurto\w*|robo\w*|agresion\w*|violencia|toma|asamblea\w* permanente|"
    r"perdida de (?:la )?acreditacion|caida en (?:el )?ranking)\s+(?:\w+\s+){0,3}?(?:en|de|dentro de|contra)\s+(?:la |el )?"
    + _UNAL_N
    + r"|" + _UNAL_N + r"\s+(?:\w+\s+){0,3}?(?:enfrenta|atraviesa|vive|sufre|padece|pierde|cae|retrocede|incumpl\w+|"
    r"no ha pagado|adeuda|en crisis|en paro|bloquead\w+|cerrad\w+)"
)


# Problemas propios de la Universidad: si aparecen en las oraciones UNAL, el Negativo se mantiene
# aunque la UNAL sea quien lo cuenta («la UNAL denunció un déficit en su presupuesto»).
_RX_PROBLEMA_PROPIO = re.compile(
    r"\b(?:deficit|desfinanci\w*|crisis (?:financiera|presupuestal|institucional)|paro\b|bloque\w*|tropel\w*|"
    r"disturbio\w*|encapuchad\w*|papas? bomba|acoso\w*|abuso sexual|hurto\w*|robo\w*|corrupcion|"
    r"irregularidad\w*|sobrecosto\w*|detrimento|hallazgo\w* fiscal\w*|deterioro|infraestructura en riesgo|"
    r"desercion|recorte\w*|deuda\w*|asamblea\w* permanente|toma de (?:la|el) (?:edificio|rectoria|sede))"
)


def _norm_tono(texto) -> str:
    try:
        from unidecode import unidecode
        t = unidecode(str(texto or "")).lower()
    except ImportError:
        t = str(texto or "").lower()
    return re.sub(r"\s+", " ", t)


def es_critica_a_unal(titulo, texto_unal) -> bool:
    """True si el título o las oraciones que mencionan a la UNAL la critican o la muestran en un problema."""
    return bool(_RX_CRITICA_UNAL.search(_norm_tono(titulo)) or _RX_CRITICA_UNAL.search(_norm_tono(texto_unal)))


# La UNAL actúa para defenderse o defender la verdad (denuncia, desmiente, aclara…) → Positivo
_RX_UNAL_DEFIENDE = re.compile(
    _UNAL_N + r"(?:,[^,]{0,80},)?\s+(?:\w+\s+){0,3}?"
    r"(?:denunci\w+|desminti\w+|desmient\w+|aclar\w+|alert\w+|advirti\w+ sobre|rechaz\w+|"
    r"verific\w+|nego|niega|interpus\w+|instaur\w+|present\w+ (?:una |la )?denuncia|acudi\w+ a la fiscalia|"
    r"confirm\w+ (?:la |que )?(?:falsedad|fals\w+|no (?:es|era|fue|corresponde))|"
    r"certific\w+ que (?:no|nunca)|tom\w+ (?:medidas|acciones legales))"
    r"|(?:denunciad[oa]s?|desmentid[oa]s?|alertad[oa]s?) por (?:la |el )?" + _UNAL_N
)


def tono_por_rol_unal(titulo, texto_unal):
    """
    Decide el tono según el papel de la UNAL en la noticia, o None si no aplica:
      * Crítica o problema propio de la Universidad → None (se respeta el modelo).
      * La UNAL denuncia/desmiente/aclara para defenderse → "Positivo".
      * La UNAL solo es fuente, informa o expidió el título de alguien → "Neutro".
    """
    t = _norm_tono(titulo)
    x = _norm_tono(texto_unal)
    if es_critica_a_unal(t, x) or _RX_PROBLEMA_PROPIO.search(x) or _RX_PROBLEMA_PROPIO.search(t):
        return None
    if _RX_UNAL_DEFIENDE.search(x) or _RX_UNAL_DEFIENDE.search(t):
        return "Positivo"
    if _RX_UNAL_ACTOR.search(x) or _RX_UNAL_ACTOR.search(t) or _RX_UNAL_FUENTE.search(x) or _RX_UNAL_FUENTE.search(t):
        return "Neutro"
    return None


def ajustar_tono_por_grupo(tonos, grupos, titulos, textos_unal) -> list:
    """
    Aplica `tono_por_rol_unal` a cada grupo de noticias similares (todas juntas), para que la regla
    no se pierda en el voto de mayoría. Solo corrige Negativos (a Neutro o Positivo) y Neutros
    a Positivo cuando la UNAL se defiende; nunca baja un Positivo. Si alguna noticia del grupo
    critica a la UNAL, el grupo conserva el tono del modelo.
    """
    from collections import defaultdict
    miembros = defaultdict(list)
    for i, g in enumerate(grupos if grupos else range(len(tonos))):
        miembros[g].append(i)
    out = list(tonos)
    for idxs in miembros.values():
        decisiones = [tono_por_rol_unal(titulos[i], textos_unal[i]) for i in idxs]
        if any(d is None and (_RX_PROBLEMA_PROPIO.search(_norm_tono(textos_unal[i]))
                              or es_critica_a_unal(titulos[i], textos_unal[i]))
               for d, i in zip(decisiones, idxs)):
            continue
        objetivo = "Positivo" if "Positivo" in decisiones else ("Neutro" if "Neutro" in decisiones else None)
        if objetivo is None:
            continue
        for i in idxs:
            if out[i] == "Negativo" or (objetivo == "Positivo" and out[i] == "Neutro"):
                out[i] = objetivo
    return out


def ajustar_negativo_no_critico(tono, titulo, texto_unal) -> str:
    """
    Un Negativo pasa a Neutro cuando la UNAL no es el blanco de la crítica, sino quien
    denuncia/aclara/informa, la fuente del dato o la institución que expidió un título
    (p. ej. «La Universidad Nacional ya había denunciado la presunta falsedad del diploma de la
    representante…»). Si hay señales de crítica o problema de la propia Universidad, se mantiene.
    """
    if tono != "Negativo":
        return tono
    t = _norm_tono(titulo)
    x = _norm_tono(texto_unal)
    if es_critica_a_unal(t, x) or _RX_PROBLEMA_PROPIO.search(x) or _RX_PROBLEMA_PROPIO.search(t):
        return tono
    if _RX_UNAL_ACTOR.search(x) or _RX_UNAL_ACTOR.search(t) or _RX_UNAL_FUENTE.search(x) or _RX_UNAL_FUENTE.search(t):
        return "Neutro"
    return tono
