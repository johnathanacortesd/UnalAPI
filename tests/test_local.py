"""Pruebas de los motores sin API key (Ollama simulado, palabras clave y entrenamiento de PKL)."""
import asyncio
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import joblib
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from clasificador import NOMBRES_TEMAS, ErrorClasificador  # noqa: E402
from clasificador_local import ClasificadorLocal  # noqa: E402
from palabras_clave import tema_por_palabras_clave, tono_por_palabras_clave  # noqa: E402
import entrenar_pkl  # noqa: E402


class FakeOllama(BaseHTTPRequestHandler):
    config = {}
    peticiones = []

    def log_message(self, *a):
        pass

    def _send(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self._send(200, {"models": [{"name": n} for n in FakeOllama.config.get("instalados", ["qwen3.5:9b"])]})

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        FakeOllama.peticiones.append(req)
        cfg = FakeOllama.config
        if cfg.get("rechaza_think") and "think" in req:
            return self._send(400, {"error": f"{req['model']} does not support thinking"})
        assert req["stream"] is False and req["options"]["temperature"] == 0
        props = req["format"]["properties"]
        campo = "tema" if "tema" in props else "tono"
        usuario = req["messages"][-1]["content"].lower()
        if "rompe" in usuario:
            return self._send(200, {"message": {"content": "no es json"}})
        if campo == "tema":
            valor = "Acreditación y calidad educativa" if "ranking" in usuario else "Vida universitaria"
        else:
            valor = "Negativo" if "bloque" in usuario else "Neutro"
        assert valor in props[campo]["enum"]
        self._send(200, {"message": {"content": json.dumps({"evidencia": "x", campo: valor})},
                         "prompt_eval_count": 900, "eval_count": 15})


@pytest.fixture()
def ollama():
    srv = HTTPServer(("127.0.0.1", 0), FakeOllama)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    FakeOllama.config, FakeOllama.peticiones = {}, []
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()


def correr(clf, fn):
    async def go():
        try:
            return await fn(clf)
        finally:
            await clf.cerrar()
    return asyncio.run(go())


def test_ollama_tema_y_tono(ollama):
    clf = ClasificadorLocal("Universidad Nacional", ["UNAL"], url=ollama)

    async def fn(c):
        modelo = await c.verificar()
        temas = await c.clasificar_temas(["UNAL sube en el ranking QS", "Torneo"], ["", ""])
        tonos = await c.clasificar_tonos(["Estudiantes bloquean la 26", "Rector José Ismael Peña habla"], ["", ""])
        return modelo, temas, tonos
    modelo, temas, tonos = correr(clf, fn)
    assert modelo == "qwen3.5:9b"
    assert temas == ["Acreditación y calidad educativa", "Vida universitaria"]
    assert tonos == ["Negativo", "Positivo"] and clf.tonos_por_vocero == 1
    assert clf.costo == 0.0 and clf.tokens_in > 0
    assert all(p["format"]["type"] == "object" for p in FakeOllama.peticiones)


def test_ollama_usa_el_primer_modelo_instalado(ollama):
    FakeOllama.config = {"instalados": ["llama3.2:3b", "gemma4:e4b"]}
    assert correr(ClasificadorLocal("UNAL", url=ollama), lambda c: c.verificar()) == "gemma4:e4b"


def test_ollama_sin_modelo_falla_con_instrucciones(ollama):
    FakeOllama.config = {"instalados": []}
    with pytest.raises(ErrorClasificador, match="ollama pull"):
        correr(ClasificadorLocal("UNAL", url=ollama), lambda c: c.verificar())


def test_ollama_apagado_falla_ruidosamente():
    with pytest.raises(ErrorClasificador, match="Ollama"):
        correr(ClasificadorLocal("UNAL", url="http://127.0.0.1:9", timeout=2), lambda c: c.verificar())


def test_modelo_sin_think_se_reintenta(ollama):
    FakeOllama.config = {"rechaza_think": True}
    clf = ClasificadorLocal("UNAL", url=ollama)

    async def fn(c):
        await c.verificar()
        return await c.clasificar_temas(["ranking"], [""])
    assert correr(clf, fn) == ["Acreditación y calidad educativa"]


def test_respuesta_invalida_usa_palabras_clave_y_avisa(ollama):
    clf = ClasificadorLocal("UNAL", url=ollama)

    async def fn(c):
        await c.verificar()
        return await c.clasificar_temas(["Rompe: estudiantes bloquean la entrada"], [""])
    assert correr(clf, fn) == ["Conflicto, orden público y seguridad"]
    assert len(clf.avisos) == 1 and "palabras clave" in clf.avisos[0]


def test_motor_palabras_sin_red():
    clf = ClasificadorLocal("UNAL", motor="palabras")

    async def fn(c):
        await c.verificar()
        return await c.clasificar_temas(["Comisión Sexta debate la reforma a la Ley 30"], [""]), \
            await c.clasificar_tonos(["Docente de la UNAL denunciado por acoso"], [""])
    temas, tonos = correr(clf, fn)
    assert temas == ["Reforma a la educación superior"] and tonos == ["Negativo"]


@pytest.mark.parametrize("titulo,resumen,esperado", [
    ("UNAL abre inscripciones a 12 nuevos programas de posgrado", "", "Formación académica"),
    ("Investigadores de la UNAL identifican proteína asociada al Alzheimer", "", "Salud pública y ciencias de la salud"),
    ("Grupo de la UNAL desarrolla prótesis de bajo costo y solicita patente", "", "Innovación y transferencia tecnológica"),
    ("Estudiantes bloquean la calle 26 en protesta", "Encapuchados lanzaron papas bomba.", "Conflicto, orden público y seguridad"),
    ("Consejo Superior Universitario elige nuevo rector de la UNAL", "", "Política y gestión institucional"),
    ("UNAL sube 20 puestos en el ranking QS", "", "Acreditación y calidad educativa"),
    ("Torneo interfacultades de fútbol reúne a 800 estudiantes", "", "Vida universitaria"),
    ("UNAL entrega 500 apoyos alimentarios a estudiantes", "", "Bienestar universitario"),
    ("UNAL firma convenio de doble titulación con universidad alemana", "", "Internacionalización"),
    ("Déficit de la universidad pública supera el billón de pesos", "", "Financiamiento y presupuesto"),
    ("Museo de Arte de la UNAL inaugura exposición", "", "Cultura y patrimonio"),
    ("Nuevas especies de ranas halladas en páramos", "Investigadores reportan biodiversidad.", "Medio ambiente y sostenibilidad"),
])
def test_ejemplos_del_prompt_por_palabras_clave(titulo, resumen, esperado):
    assert tema_por_palabras_clave(titulo, resumen) == esperado


def test_tono_palabras_clave():
    assert tono_por_palabras_clave("La UNAL gana premio nacional de ingeniería", "") == "Positivo"
    assert tono_por_palabras_clave("Procuraduría abre investigación por irregularidades en la UNAL", "") == "Negativo"
    assert tono_por_palabras_clave("Calendario de inscripciones", "") == "Neutro"


def test_entrenar_pkl(tmp_path):
    base = {
        "Acreditación y calidad educativa": ["ranking QS posición universidad", "acreditación alta calidad CNA"],
        "Conflicto, orden público y seguridad": ["bloqueo tropel encapuchados", "protesta disturbios ESMAD"],
        "Salud pública y ciencias de la salud": ["hospital pacientes vacuna", "enfermedad dengue medicina"],
    }
    filas = []
    for tema, frases in base.items():
        for i in range(15):
            f = frases[i % 2]
            filas.append({"Título": f"{f} noticia {i}", "Resumen - Aclaracion": f"{f} detalle {i} {tema}",
                          "Tema IA": tema, "Tono IA": "Negativo" if "bloqueo" in f or "protesta" in f else "Positivo"})
    xlsx = tmp_path / "informe.xlsx"
    pd.DataFrame(filas).to_excel(xlsx, index=False)
    salida = tmp_path / "tema.pkl"
    acc = entrenar_pkl.entrenar([str(xlsx)], "Tema IA", set(NOMBRES_TEMAS), str(salida))
    assert acc > 0.9
    modelo = joblib.load(salida)
    from textos import texto_para_embedding
    assert modelo.predict([texto_para_embedding("Nuevo bloqueo con tropel", "")])[0] == \
        "Conflicto, orden público y seguridad"
