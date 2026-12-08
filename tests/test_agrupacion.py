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
