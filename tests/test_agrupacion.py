"""Pruebas de la agrupación de noticias iguales/similares (mismo tono y tema por grupo)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from textos import agrupar_noticias_similares, unificar_por_grupo  # noqa: E402

R1 = ("La Universidad Nacional de Colombia abrió la convocatoria de admisión para el primer "
      "semestre de 2027 con más de 4.000 cupos en sus nueve sedes del país.")
R2 = ("Estudiantes de la Universidad Nacional bloquearon la entrada de la Ciudad Universitaria "
      "en Bogotá en protesta por el aumento de los costos de matrícula.")
R3 = ("Investigadores de la UNAL desarrollaron una vacuna veterinaria contra la fiebre aftosa "
      "que será probada en fincas ganaderas de Córdoba y Sucre.")


def _mismo(g, *idx):
    return len({g[i] for i in idx}) == 1


def _distinto(g, a, b):
    return g[a] != g[b]


def test_titulo_igual_con_sufijo_de_medio():
    t = ["UNAL abre convocatoria de admisiones 2027 | El Tiempo",
         "UNAL abre convocatoria de admisiones 2027 - Semana",
         "Estudiantes bloquean la entrada de la Ciudad Universitaria"]
    g = agrupar_noticias_similares(t, [R1, "Texto distinto del resumen uno sin relación alguna aquí.", R2], ["", "", ""])
    assert _mismo(g, 0, 1)
    assert _distinto(g, 0, 2)


def test_resumen_truncado_en_otro_medio():
    t = ["Admisiones UNAL", "Abren inscripciones", "Protesta en la Nacional"]
    r = [R1, R1[:110] + "...", R2]
    g = agrupar_noticias_similares(t, r, ["", "", ""])
    assert _mismo(g, 0, 1)
    assert _distinto(g, 0, 2)


def test_resumen_similar_con_cambios_menores():
    r_mod = R1.replace("abrió", "abre").replace("más de 4.000", "4.000").replace("país", "territorio nacional")
    g = agrupar_noticias_similares(["A1 titulo uno", "B2 otro titulo", "C3 tercero"], [R1, r_mod, R3], ["", "", ""])
    assert _mismo(g, 0, 1)
    assert _distinto(g, 0, 2)


def test_cadena_transitiva_misma_noticia():
    # A y C solo se relacionan a través de B (B tiene el título de A y el resumen de C)
    t = ["La UNAL lanza vacuna contra la fiebre aftosa", "La UNAL lanza vacuna contra la fiebre aftosa",
         "Nueva vacuna veterinaria"]
    r = ["Resumen corto distinto que habla de otra cosa para el medio A y nada más.", R3, R3]
    g = agrupar_noticias_similares(t, r, ["", "", ""])
    assert _mismo(g, 0, 1, 2)


def test_noticias_distintas_no_se_mezclan():
    t = ["Universidad Nacional: abre becas para posgrado",
         "Universidad Nacional: estudiantes bloquean la entrada",
         "Universidad Nacional: investigadores crean vacuna"]
    g = agrupar_noticias_similares(t, [R1, R2, R3], ["", "", ""])
    assert len(set(g)) == 3


def test_unificar_tono_y_tema_por_grupo():
    t = ["UNAL abre convocatoria de admisiones 2027 | El Tiempo",
         "UNAL abre convocatoria de admisiones 2027 | Caracol",
         "UNAL abre convocatoria de admisiones 2027 | RCN",
         "Estudiantes bloquean la entrada de la Ciudad Universitaria"]
    g = agrupar_noticias_similares(t, [R1, R1, R1[:100], R2], [""] * 4)
    tonos = unificar_por_grupo(["Positivo", "Neutro", "Positivo", "Negativo"], g)
    assert tonos == ["Positivo", "Positivo", "Positivo", "Negativo"]


def test_casos_borde():
    assert agrupar_noticias_similares([], [], []) == []
    assert agrupar_noticias_similares(["x"], ["y"], [""]) == [0]
    assert len(set(agrupar_noticias_similares(["", ""], ["", ""], ["", ""]))) == 2


def test_resumen_que_empieza_igual_o_parecido():
    inicio = ("La Universidad Nacional de Colombia anunció este martes la apertura de inscripciones para "
              "su programa de admisión especial dirigido a bachilleres de municipios afectados por el conflicto armado ")
    r_a = inicio + "y explicó que el proceso estará abierto hasta el 15 de enero en su página web oficial."
    r_b = inicio.replace("este martes", "el martes") + ("según el vicerrector, se esperan más de 8.000 aspirantes de "
                                                        "todo el país, en especial de Cauca, Nariño y Chocó.")
    g = agrupar_noticias_similares(["Admisión especial UNAL", "Nuevo programa PAES"], [r_a, r_b], ["", ""])
    assert _mismo(g, 0, 1)


# ── Tono: Negativo solo si es crítica contra la UNAL ────────────────────────
from textos import ajustar_negativo_no_critico  # noqa: E402


def test_unal_denuncia_no_es_negativo():
    x = ("La Universidad Nacional ya había denunciado la presunta falsedad del diploma de la "
         "representante Verónica Estrada.")
    assert ajustar_negativo_no_critico("Negativo", "Polémica por el diploma de la representante", x) == "Neutro"


def test_unal_como_fuente_no_es_negativo():
    assert ajustar_negativo_no_critico(
        "Negativo", "Aumenta la contaminación", "Según la Universidad Nacional, la contaminación aumentó 30%.") == "Neutro"


def test_criticas_a_la_unal_siguen_negativas():
    casos = [
        "Estudiantes denuncian acoso sexual en la Universidad Nacional.",
        "La Procuraduría abrió investigación contra la Universidad Nacional por sobrecostos.",
        "La Universidad Nacional enfrenta un déficit de 200.000 millones.",
        "Encapuchados bloquearon la entrada de la Ciudad Universitaria.",
        "La Universidad Nacional denunció un déficit de 200.000 millones en su presupuesto.",
        "Fuertes críticas a la Universidad Nacional por la elección del rector.",
    ]
    for x in casos:
        assert ajustar_negativo_no_critico("Negativo", "", x) == "Negativo", x


def test_solo_toca_negativos():
    x = "La Universidad Nacional denunció la falsedad del diploma."
    assert ajustar_negativo_no_critico("Positivo", "", x) == "Positivo"
    assert ajustar_negativo_no_critico("Neutro", "", x) == "Neutro"


def test_titulos_similares_por_palabras_clave():
    pares = [
        ("Universidad Nacional abre convocatoria de admisión 2027", "UNAL abre convocatoria de admisión para 2027"),
        ("Polémica por diploma falso de Verónica Estrada",
         "Polémica por el diploma falso de la representante Verónica Estrada"),
        ("Rector de la UNAL advierte crisis financiera", "Rector de la Universidad Nacional advierte crisis financiera"),
    ]
    for a, b in pares:
        g = agrupar_noticias_similares([a, b], ["resumen a distinto " * 5, "otro texto b diferente " * 5], ["", ""])
        assert g[0] == g[1], (a, b)
    g = agrupar_noticias_similares(
        ["Verónica Estrada presenta proyecto de ley de educación", "Verónica Estrada: diploma falso de la Universidad Nacional"],
        ["resumen a distinto " * 5, "otro texto b diferente " * 5], ["", ""])
    assert g[0] != g[1]


from textos import ajustar_tono_por_grupo  # noqa: E402


def test_unal_denuncia_falsedad_es_positivo_en_todo_el_grupo():
    x = ("La Universidad Nacional ya había denunciado la presunta falsedad del diploma de la "
         "representante Verónica Estrada.")
    tonos = ajustar_tono_por_grupo(
        ["Negativo", "Negativo", "Negativo"], [0, 0, 0],
        ["Diploma de Estrada", "Estrada en polémica", "Diploma falso"],
        [x, "La representante estudió en la Universidad Nacional, según su hoja de vida.", ""])
    assert tonos == ["Positivo", "Positivo", "Positivo"]


def test_grupo_con_critica_a_unal_conserva_negativo():
    tonos = ajustar_tono_por_grupo(
        ["Negativo", "Negativo"], [0, 0], ["", ""],
        ["La Universidad Nacional denunció la falsedad del diploma.",
         "Fuertes críticas a la Universidad Nacional por no detectar el diploma falso."])
    assert tonos == ["Negativo", "Negativo"]
