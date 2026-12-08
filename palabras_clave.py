"""
Clasificación de TEMA y TONO por palabras clave (sin IA, sin API key, sin dependencias pesadas).

Se usa:
  * como motor principal del modo "Palabras clave (sin IA)";
  * como respaldo del modo API/Ollama cuando el modelo no responde.

Cómo funciona
-------------
Cada tema tiene una lista de expresiones regulares con peso. El texto se normaliza (minúsculas,
sin tildes) y se puntúa así:
    puntaje = 3 × aciertos en el TÍTULO + 2 × aciertos en el PRIMER PÁRRAFO + 1 × aciertos en el resto
Las categorías específicas reciben un pequeño bono porque, cuando aplican, son más informativas.
Si ningún tema supera el umbral se devuelve la categoría residual "Vida universitaria".

Para añadir términos basta con editar LEXICO_TEMAS / LEXICO_TONO. Las expresiones usan texto
normalizado (sin tildes, en minúscula); `\\w*` permite cubrir variantes (bloque\\w* → bloqueo, bloquean…).
"""
import re
from typing import Dict, List, Optional, Sequence, Tuple

from unidecode import unidecode

TEMA_RESIDUAL = "Vida universitaria"
LONG_PRIMER_PARRAFO = 400
LONG_MAX_TEXTO = 4000
UMBRAL_TEMA = 2.0          # por debajo de este puntaje se usa la categoría residual
BONO_ESPECIFICAS = 1.25


def normalizar(texto) -> str:
    return re.sub(r"\s+", " ", unidecode(str(texto or "")).lower()).strip()


# ──────────────────────────────────────────────────────────────────────────────
# Léxico de TEMAS (patrón regex sobre texto normalizado, peso)
# ──────────────────────────────────────────────────────────────────────────────
LEXICO_TEMAS: Dict[str, List[Tuple[str, float]]] = {
    # ── específicas ───────────────────────────────────────────────────────────
    "Reforma a la educación superior": [
        (r"\bley 30\b", 4), (r"reforma (a|de) la (ley 30|educacion superior)", 5),
        (r"proyecto de ley (de|sobre) educacion superior", 4), (r"sistema de educacion superior", 2),
        (r"reforma (a la )?educa", 3), (r"articulos? 86 y 87", 3), (r"gratuidad (en la )?(educacion|matricula)", 2),
    ],
    "Acreditación y calidad educativa": [
        (r"\bacredita\w*", 3), (r"\branking\w*", 3), (r"\bqs\b", 3), (r"\bscimago\w*", 3),
        (r"times higher education|\bthe ranking", 3), (r"\bu-?sapiens\b|\bshanghai\b|\bwebometrics\b", 3),
        (r"\bcna\b|consejo nacional de acreditacion", 3), (r"alta calidad", 2), (r"pares academicos", 2),
        (r"mejores universidades", 3), (r"\bescalafon\b", 2), (r"registro calificado", 3),
        (r"pruebas? saber pro", 2),
    ],
    "Propiedad intelectual y derechos de autor": [
        (r"derechos? de autor", 4), (r"propiedad intelectual", 4), (r"acceso abierto", 3),
        (r"\bplagio\w*", 3), (r"registro de (la )?marca", 2), (r"\bpirateria\b", 2),
    ],
    "Relación universidad-empresa": [
        (r"universidad[- ]empresa", 4), (r"sector (privado|productivo|empresarial)", 2),
        (r"\bempresas?\b", 1), (r"\bconsultoria\w*", 2), (r"conflictos? de interes", 3),
        (r"\bgremio\w*|\bandi\b|camara de comercio", 2), (r"financiad\w* por (la )?empresa", 3),
        (r"alianza con (la )?(compania|empresa)", 3),
    ],
    "Crisis o emergencia institucional": [
        (r"paro (indefinido|prolongado)", 5), (r"crisis (institucional|de gobernabilidad|de gobernanza)", 5),
        (r"\bintervencion\w* (de|por) (el )?(ministerio|gobierno|superintendencia)", 4),
        (r"\bescandalo\w*", 3), (r"cierre (total|indefinido) (del|de la) (campus|universidad|sede)", 4),
        (r"semanas? de paro", 3), (r"cancelacion del semestre|semestre en riesgo", 4),
        (r"\bingobernab\w*", 4), (r"(toma|ocupacion) (del|de la) (rectoria|edificio)", 3),
    ],
    # ── generales ─────────────────────────────────────────────────────────────
    "Conflicto, orden público y seguridad": [
        (r"\bbloque\w*", 3), (r"\btropel\w*", 4), (r"\bprotest\w*", 2), (r"\bdisturbio\w*", 3),
        (r"\besmad\b|\bundmo\b|antidisturbios", 4), (r"\bencapuchad\w*", 4), (r"\bvandal\w*", 3),
        (r"\bagresi\w*|\bagredi\w*", 2), (r"\bpapas? bomba\b|\bexplosivo\w*|\bpetardo\w*", 4),
        (r"\bpolicia\b", 1), (r"\bhurto\w*|\brobo\w*|\batraco\w*", 2), (r"\bamenaza\w*", 2),
        (r"\bplanton\w*|\bmovilizaci\w*|\bmarcha\w*", 2), (r"\basamblea (estudiantil|triestamentaria)", 2),
        (r"\bseguridad\b", 1), (r"\bhomicid\w*|\basesina\w*", 3), (r"\benfrentamiento\w*", 3),
        (r"\bacoso\b|\bacosador\w*|violencia sexual|violencias? basadas? en genero", 3),
        (r"orden publico", 3), (r"\bparo\b", 2), (r"\bmanifestant\w*", 3),
    ],
    "Financiamiento y presupuesto": [
        (r"\bpresupuest\w*", 3), (r"\bdeficit\b", 4), (r"\bdesfinancia\w*", 4), (r"\bfinancia(cion|miento)\b", 2),
        (r"recursos (para|de) (las )?universidades", 3), (r"\bbillones?\b", 2), (r"millones de pesos", 1),
        (r"\bfrech\b|base presupuestal", 3), (r"\bregalias\b", 2), (r"\bestampilla\w*", 3),
        (r"rendicion de cuentas", 2), (r"\bdeuda\w*|\bpasivo\w* pensional", 2), (r"\bmatricula cero\b", 2),
        (r"\bfinanz\w*", 2), (r"\bajuste fiscal|recorte\w*", 2),
    ],
    "Relaciones con el Estado y política pública": [
        (r"\bcongreso\b|\bsenado\b|camara de representantes", 2), (r"\bmineducacion\b|ministerio de educacion", 2),
        (r"\bministr[oa]\w*", 1), (r"gobierno (nacional|petro|de colombia)", 2), (r"politica publica", 3),
        (r"\bpresidente (de la republica|petro)\b|\bcasa de narino\b", 2), (r"\bdnp\b|plan nacional de desarrollo", 2),
        (r"\balcald\w*|\bgobernaci\w*|\bconcejo\b", 1), (r"\bmesa de dialogo con el gobierno", 3),
        (r"\basesor\w* (al|del) (gobierno|ministerio|estado)", 3), (r"\bminciencias\b", 2), (r"\bicetex\b", 1),
        (r"\bcontraloria\b|\bprocuraduria\b|\bdefensoria\b", 2),
    ],
    "Política y gestión institucional": [
        (r"\brector\w*", 2), (r"\bvicerrector\w*", 2), (r"consejo superior( universitario)?", 4),
        (r"consejo academico", 3), (r"\bestatut\w*", 3), (r"\bdesignaci\w*|\beleccion de rector", 3),
        (r"\bdecan[oa]\w*", 1), (r"plan (global )?de desarrollo", 2), (r"\bconsulta (estudiantil|a la comunidad)", 2),
        (r"\bposesi\w*", 2), (r"\bclaustro\w*|\bconstituyente universitaria", 3), (r"\bgobierno universitario", 3),
        (r"\brenunci\w*", 2), (r"\bencargad\w* de la rectoria", 4), (r"\bnombramiento\w*", 2),
    ],
    "Salud pública y ciencias de la salud": [
        (r"\bsalud\b", 1), (r"\bmedic(ina|o|os|a|as)\b", 2), (r"\bhospital\w*", 2), (r"hospital universitario nacional|\bhun\b", 3),
        (r"\benfermedad\w*", 2), (r"\bvirus\b|\bviral\b|\bvacuna\w*", 3), (r"\bepidemi\w*|\bpandemi\w*", 3),
        (r"\bclinic\w*", 2), (r"\bdengue\b|\bmalaria\b|\bcancer\w*|\bdiabet\w*|\balzheimer\b|\bvih\b|\bcovid\w*", 3),
        (r"\bpaciente\w*", 2), (r"\benfermeria\b|\bodontolog\w*|\bnutrici\w*|\bpsiquiatr\w*", 2),
        (r"\bfarmac\w*|\bmedicamento\w*", 2), (r"\bsalud mental\b", 1), (r"\btratamiento\w*", 1),
    ],
    "Medio ambiente y sostenibilidad": [
        (r"\bambient\w*", 2), (r"cambio climatico|\bclima\w*", 3), (r"\bbiodivers\w*", 3), (r"\becolog\w*", 2),
        (r"\bsostenib\w*", 2), (r"energias? (limpias?|renovables?|solar)", 3), (r"\bparamo\w*|\bhumedal\w*", 3),
        (r"\bdeforesta\w*|\bamazon\w*", 2), (r"\bespecies?\b", 2), (r"\brios?\b|\bcuenca\w*|\bagua\b", 1),
        (r"\bcontamina\w*|\breciclaj\w*|\bresiduos\b", 2), (r"\bincendio\w* forestal\w*|\bsequia\w*|fenomeno de la nina|\bel nino\b", 3),
        (r"\bfauna\b|\bflora\b|\bherbario\b|\bjardin botanico\b", 2), (r"\bcarbono\b|\bemisiones\b", 2),
    ],
    "Innovación y transferencia tecnológica": [
        (r"\bpatent\w*", 4), (r"spin[- ]?off", 4), (r"\bemprend\w*", 3), (r"\bprototipo\w*", 3),
        (r"\bstart[- ]?ups?\b", 3), (r"transferencia (tecnologica|de conocimiento)", 4), (r"\bdesarroll\w* (un|una) (dispositivo|sistema|equipo|robot|sensor)", 3),
        (r"\binnova\w*", 1), (r"\bincubadora\w*|\baceleradora\w*", 3), (r"\binvent\w*", 2),
    ],
    "Tecnología e innovación digital": [
        (r"inteligencia artificial|\bia\b|\bchatgpt\b|\bmachine learning|aprendizaje automatico", 3),
        (r"\bdigital\w*", 2), (r"\bciberseguridad\b|\bciberataque\w*|\bhacke\w*", 3), (r"\bsoftware\b|\bapp\b|\baplicacion movil", 2),
        (r"plataforma (virtual|digital)", 3), (r"educacion (virtual|en linea|a distancia)", 3), (r"\bvirtualidad\b", 2),
        (r"\bdatos\b|\bbig data\b|\balgoritm\w*", 1), (r"\bsupercomput\w*|\bcomputacion cuantica\b|\bsatelite\w*", 2),
        (r"\bconectividad\b|\binternet\b", 1), (r"\brobot\w*", 2),
    ],
    "Internacionalización": [
        (r"\binternacional\w*", 2), (r"\bintercambio\w*", 3), (r"doble titulaci\w*", 4), (r"movilidad (academica|estudiantil|internacional)", 4),
        (r"\bextranjer\w*", 2), (r"\bconvenio\w* con (la )?universidad (de|del)", 2),
        (r"\b(alemania|francia|espana|estados unidos|japon|china|corea|mexico|brasil|reino unido|canada|italia|union europea)\b", 1),
        (r"\bembajad\w*|\bfulbright\b|\bdaad\b|\berasmus\b", 3), (r"\bcooperacion (internacional|exterior)", 3),
    ],
    "Infraestructura y campus": [
        (r"\bedifici\w*", 3), (r"\bobras?\b", 2), (r"\bconstrucci\w*", 2), (r"\binfraestructura\w*", 3),
        (r"\blaboratorio\w*", 1), (r"\bsedes?\b", 1), (r"\bremodela\w*|\brestaura\w*|\breforzamiento\b", 3),
        (r"\binaugur\w*", 2), (r"\bbiblioteca\w*", 1), (r"\bestructural\w*|\bdemolic\w*", 3), (r"\bcampus\b", 1),
        (r"\bnueva sede\b|\bsede (tumaco|la paz|amazonia|orinoquia|caribe)\b", 3), (r"ciudad universitaria", 1),
    ],
    "Bienestar universitario": [
        (r"\bbecas?\b|\bbecad\w*", 3), (r"\bbienestar\b", 3), (r"salud mental", 3), (r"apoyos? (alimentari\w*|economic\w*|socioeconomic\w*)", 4),
        (r"\bsubsidi\w*", 2), (r"\bpermanencia\b|\bdesercion\b", 3), (r"\bresidencias? (estudiantil|universitari)\w*", 3),
        (r"\balmuerzo\w*|\bcomedor\w*|\balimentaci\w*", 2), (r"\bpsicosocial\w*|\bsuicid\w*", 3), (r"\bmatricula\w*", 1),
        (r"\bgeneracion e\b|\bjovenes en accion\b", 3),
    ],
    "Diversidad e inclusión": [
        (r"\bgenero\b", 2), (r"\binclusi\w*", 2), (r"\bdiscapacidad\w*", 4), (r"\bindigena\w*", 3), (r"\bafro\w*|\bnegritudes\b|\bpalenquer\w*|\braizal\w*", 3),
        (r"\blgbt\w*|\bdiversidad sexual\b|\btrans\b", 4), (r"\bequidad\b", 2), (r"enfoque diferencial", 4), (r"\bmujeres? en (la )?ciencia", 3),
        (r"\bdiscrimina\w*|\bracism\w*", 3), (r"\bpaz\b|\bvictimas\b|\bexcombatiente\w*|\bpaes\b|\bpeama\b", 2),
    ],
    "Cultura y patrimonio": [
        (r"\bmuseo\w*", 3), (r"\bcultur\w*", 2), (r"\barte\b|\bartistic\w*|\bartista\w*", 2), (r"\bpatrimonio\w*", 3),
        (r"\bconcierto\w*|\borquesta\w*|\bsinfonic\w*|\bmusica\w*", 3), (r"\bexposici\w*|\bmuestra artistica|\bgaleria\w*", 3),
        (r"\bfestival\w*", 2), (r"\bteatro\w*|\bdanza\w*|\bcine\b|\bpelicula\w*|\bdocumental\w*", 2),
        (r"\blibro\w*|\bferia del libro|\bfilbo\b|\bliteratur\w*|\bpoesia\b|\beditorial\b", 2), (r"\barchivo historico|\bcoleccion\w*", 2),
        (r"\bradio unal|\bunimedios\b|\bun radio\b", 1),
    ],
    "Extensión y proyección social": [
        (r"\bcomunidad\w*", 1), (r"\bterritori\w*", 2), (r"\bvoluntari\w*", 3), (r"\bextension\b", 3),
        (r"\bcampesin\w*|\brural\w*|\bveredas?\b", 2), (r"\bpoblaci\w* vulnerable\w*", 3), (r"\bbrigada\w*", 3),
        (r"\bconsultorio juridico\b|\bcapacitaci\w*|\bdiplomado\w* gratuito", 2), (r"\bproyeccion social\b|\bimpacto social\b", 3),
        (r"\bmunicipio\w*|\bregion\w*", 1),
    ],
    "Investigación y ciencia": [
        (r"\binvestigaci\w*", 2), (r"\binvestigador\w*", 2), (r"\bcientific\w*", 2), (r"\bestudio\b", 1),
        (r"\bhallazgo\w*|\bdescubr\w*", 3), (r"\bpublicaci\w*|\brevista (cientifica|nature|science)", 2),
        (r"grupo de investigacion", 3), (r"\bnueva especie\b", 2), (r"\bfisica\b|\bquimica\b|\bmatematic\w*|\bastronom\w*|\bgenetic\w*|\bgenom\w*", 2),
        (r"\barqueolog\w*|\bpaleontolog\w*|\bfosil\w*", 3), (r"\bciencia\b", 1),
    ],
    "Formación académica": [
        (r"\bprogramas? (academico|de pregrado|de posgrado|curricular)\w*", 3), (r"\bpregrado\w*", 3), (r"\bposgrado\w*", 3),
        (r"\bmaestria\w*|\bdoctorado\w*|\bespecializaci\w*", 2), (r"\badmisi\w*|\binscripci\w*|\bexamen de admision", 3),
        (r"\bnueva carrera|\bcarreras?\b", 2), (r"\bcursos?\b|\beducacion continua\b|\bdiplomado\w*", 2), (r"\bdocencia\b|\bpedagog\w*", 2),
        (r"\bestudiantes? de\b", 1), (r"\bbachiller\w*", 1), (r"\bcupos?\b", 2), (r"\bcalendario academico\b|\bsemestre\b", 1),
    ],
    "Opinión y análisis experto": [
        (r"\bprofesor\w*", 1), (r"\bexpert[oa]\w*", 2), (r"\bdocente\w*", 1), (r"\banalista\w*|\bexplic\w*|\badvierte\w*|\bsegun\b", 1),
        (r"\bcolumna\w*|\bopinion\b|\bcolumnista\w*", 3), (r"\beconomista\w*|\bpolitolog\w*|\bsociolog\w*|\bhistoriador\w*", 2),
        (r"\binflacion\b|\breforma tributaria\b|\belecciones\b|\bdolar\b|\bpib\b|\breforma pensional\b|\breforma laboral\b", 2),
        (r"\bentrevista\w*", 1),
    ],
    TEMA_RESIDUAL: [
        (r"\bgrados?\b|\bgraduad\w*|\bceremonia\w*", 2), (r"\btorneo\w*|\bdeport\w*|\bfutbol\b|\bcampeon\w*|\batleta\w*|\bjuegos universitarios", 2),
        (r"\baniversario\w*|\bcelebra\w*", 1), (r"\bestudiantes?\b", 0.5), (r"\bcomunidad universitaria\b", 1),
    ],
}

TEMAS_ESPECIFICOS = {
    "Reforma a la educación superior", "Acreditación y calidad educativa",
    "Propiedad intelectual y derechos de autor", "Relación universidad-empresa",
    "Crisis o emergencia institucional",
}

_COMPILADO_TEMAS = {t: [(re.compile(p), w) for p, w in pats] for t, pats in LEXICO_TEMAS.items()}


def _contar(regex: "re.Pattern", texto: str) -> int:
    return len(regex.findall(texto)) if texto else 0


def puntajes_tema(titulo: str, resumen: str) -> Dict[str, float]:
    """Puntaje por tema (útil para depurar o mostrar alternativas)."""
    t = normalizar(titulo)
    r = normalizar(resumen)[:LONG_MAX_TEXTO]
    p1, resto = r[:LONG_PRIMER_PARRAFO], r[LONG_PRIMER_PARRAFO:]
    puntajes: Dict[str, float] = {}
    for tema, pats in _COMPILADO_TEMAS.items():
        s = 0.0
        for rx, w in pats:
            # saturación: un término repetido 10 veces no debe aplastar al resto
            s += w * (3 * min(_contar(rx, t), 2) + 2 * min(_contar(rx, p1), 3) + min(_contar(rx, resto), 3))
        if tema in TEMAS_ESPECIFICOS:
            s *= BONO_ESPECIFICAS
        puntajes[tema] = s
    return puntajes


def tema_por_palabras_clave(titulo: str, resumen: str, umbral: float = UMBRAL_TEMA) -> str:
    """SIEMPRE devuelve un tema de la taxonomía."""
    puntajes = puntajes_tema(titulo, resumen)
    # La residual solo gana si ninguna otra supera el umbral.
    candidatos = {k: v for k, v in puntajes.items() if k != TEMA_RESIDUAL}
    mejor = max(candidatos, key=candidatos.get)
    return mejor if candidatos[mejor] >= umbral else TEMA_RESIDUAL


# ──────────────────────────────────────────────────────────────────────────────
# Léxico de TONO (impacto sobre la reputación de la institución)
# ──────────────────────────────────────────────────────────────────────────────
LEXICO_TONO_POSITIVO: List[Tuple[str, float]] = [
    (r"\bpremi\w*|\bgalardon\w*|\bdistinci\w*|\breconocimiento\w*|\bhomenaje\w*", 3),
    (r"\bprimer (lugar|puesto)|\bmejor(es)? universidad\w*|\blider\w*|\bencabeza\w*|\btop \d+", 3),
    (r"\bsube\w*|\bescala\w*|\bavanza\w*|\bascien\w*|\bfortalece\w*|\bconsolida\w*", 1.5),
    (r"\blogr\w*|\bexito\w*|\bhito\w*", 2),
    (r"\bdesarroll\w*|\bcrea\w*|\binnova\w*|\bpatent\w*|\bhallazgo\w*|\bdescubr\w*", 1.5),
    (r"\bbecas?\b|\bbecari\w*|\bapoyos?\b|\bbeneficia\w*|\bgratuit\w*|\bconvocatoria\w*", 1.5),
    (r"\binaugur\w*|\bnuevo\w* (programa|sede|edificio|laboratorio)|\blanzamiento\b|\blanza\w*", 2),
    (r"\balianza\w*|\bconvenio\w*|\bacuerdo\w*|\bcooperacion\b", 1.5),
    (r"\bacreditad\w*|\balta calidad\b", 2),
    (r"\bdestac\w*|\bsobresal\w*|\breferente\b|\bpionera?\b|\borgullo\b|\baport\w*", 2),
    (r"\bgana\w*|\bobtiene\b|\bcampeon\w*|\bmedalla\w*", 2),
    # Acciones, gestiones, eventos y participaciones
    (r"\b(participa\w*|representa\w*|gestion\w*|impulsa\w*|promueve\w*|organiza\w*)\b", 1.5),
    (r"\b(evento\w*|encuentro\w*|simposio\w*|festival\w*|concierto\w*|exposicion\w*|feria\w*|foro\w*|jornada\w*)\b", 1.5),
    (r"\b(maestr[oa]\w*|egresad\w*)\b", 1.0),
]
LEXICO_TONO_NEGATIVO: List[Tuple[str, float]] = [
    (r"\bdenunci\w*|\bacoso\b|\bacosador\w*|\babuso\w*|\bviolencia\w*", 3),
    (r"\bparo\b|\bbloque\w*|\btropel\w*|\bdisturbio\w*|\bencapuchad\w*|\bvandal\w*|\bexplosivo\w*|\bpapas? bomba", 3),
    (r"\birregularidad\w*|\bcorrupci\w*|\bdetrimento\b|\bsobrecosto\w*|\bpeculado\b|\bhallazgos? fiscal\w*", 4),
    (r"\b(abre|apertura de|inicia) (una )?investigaci\w*|\binvestigaci\w* (disciplinaria|penal|fiscal)|\bprocuraduria\b|\bfiscalia\b|\bcontraloria\b", 3),
    (r"\bdeficit\b|\bdesfinancia\w*|\bcrisis\b|\bquiebra\b|\bdeuda\w*", 2.5),
    (r"\bcritic\w*|\bacusa\w*|\batac\w*|\bataque\w*|\bsenalamiento\w*|\bcuestion\w*|\bpolemic\w*|\bescandalo\w*|\brechaz\w*|\bindignaci\w*|\breproch\w*", 2.5),
    (r"\bmuert\w*|\bfallec\w*|\bherid\w*|\baccidente\w*|\bhurto\w*|\brobo\w*|\bagresi\w*|\bagredi\w*|\bamenaza\w*", 2.5),
    (r"\bcierre\w*|\bsuspend\w*|\bcancela\w*|\bfalla\w*|\bcolaps\w*|\bdeterior\w*|\bincumpl\w*|\bnegligenci\w*", 2),
    (r"\b(cae|caida|baja|pierde|retrocede)\w* (en el|del|de) ranking|\bpierde\w* la acreditacion", 3),
    (r"\bdemanda\w*|\bsancion\w*|\bmulta\w*|\bfraude\w*|\bplagio\w*", 2.5),
]
_RX_POS = [(re.compile(p), w) for p, w in LEXICO_TONO_POSITIVO]
_RX_NEG = [(re.compile(p), w) for p, w in LEXICO_TONO_NEGATIVO]
_RX_UNAL_CERCA = re.compile(
    r"\b(?:universidad nacional|unal|u\.?\s?nacional|la nacho|la nacional|hospital universitario nacional|ciudad universitaria)\b"
)
UMBRAL_TONO = 3.0


def puntaje_tono(titulo: str, resumen: str) -> float:
    """> 0 positivo, < 0 negativo."""
    t = normalizar(titulo)
    r = normalizar(resumen)[:LONG_MAX_TEXTO]
    p1, resto = r[:LONG_PRIMER_PARRAFO], r[LONG_PRIMER_PARRAFO:]

    def suma(rxs):
        return sum(w * (3 * min(_contar(rx, t), 2) + 2 * min(_contar(rx, p1), 3) + min(_contar(rx, resto), 2))
                   for rx, w in rxs)
    return suma(_RX_POS) - suma(_RX_NEG)


def _ventana_cercana_unal(texto_norm: str, radio_chars: int = 140) -> str:
    """Extrae los fragmentos alrededor de las menciones a la UNAL para darles doble peso."""
    partes = []
    for m in _RX_UNAL_CERCA.finditer(texto_norm):
        ini = max(0, m.start() - radio_chars)
        fin = min(len(texto_norm), m.end() + radio_chars)
        partes.append(texto_norm[ini:fin])
    return " ".join(partes)


def refinar_tono_por_palabras_clave(
    tono_actual: str,
    titulo: str,
    texto_unal: str,
    resumen: str = "",
    extra_pos: Optional[Sequence[str]] = None,
    extra_neg: Optional[Sequence[str]] = None,
) -> str:
    """
    Ajusta el tono usando palabras clave cercanas a la mención UNAL en `texto`:
    - Neutro -> Positivo cuando hay acciones, gestiones, eventos, participaciones o logros claros.
    - Neutro / Positivo -> Negativo cuando hay críticas, acusaciones, ataques o denuncias claras.
    """
    t = normalizar(titulo)
    base = normalizar(texto_unal or resumen)[:LONG_MAX_TEXTO]
    cerca = _ventana_cercana_unal(base)

    def _puntaje(rxs, extras):
        s = 0.0
        for rx, w in rxs:
            s += w * (2.0 * min(_contar(rx, t), 2) + 1.5 * min(_contar(rx, cerca), 2) + 1.0 * min(_contar(rx, base), 3))
        for kw in (extras or []):
            k = normalizar(kw)
            if not k:
                continue
            rx_k = re.compile(rf"\b{re.escape(k)}\w*")
            if rx_k.search(t) or rx_k.search(cerca):
                s += 3.5
            elif rx_k.search(base):
                s += 2.5
        return s

    s_pos = _puntaje(_RX_POS, extra_pos)
    s_neg = _puntaje(_RX_NEG, extra_neg)

    if tono_actual == "Neutro" and s_pos >= 3.0 and s_neg < 2.0:
        return "Positivo"
    if tono_actual in ("Neutro", "Positivo") and s_neg >= 3.5 and s_neg > s_pos * 1.2:
        return "Negativo"
    return tono_actual


def tono_por_palabras_clave(titulo: str, resumen: str, umbral: float = UMBRAL_TONO) -> str:
    s = puntaje_tono(titulo, resumen)
    if s >= umbral:
        return "Positivo"
    if s <= -umbral:
        return "Negativo"
    return "Neutro"


def clasificar_lote(titulos: Sequence[str], resumenes: Sequence[str], campo: str = "tema",
                    fijos: Optional[Dict[int, str]] = None) -> List[str]:
    fijos = fijos or {}
    f = tema_por_palabras_clave if campo == "tema" else tono_por_palabras_clave
    return [fijos[i] if i in fijos else f(titulos[i], resumenes[i]) for i in range(len(titulos))]
