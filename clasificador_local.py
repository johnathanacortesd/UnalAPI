"""
Clasificación de TONO y TEMA SIN API key y sin costo.

Dos motores, con la MISMA interfaz que `ClasificadorIA` (verificar / clasificar_temas /
clasificar_tonos / cerrar), para que la app los use indistintamente:

  * motor="ollama"   → LLM abierto que corre en tu propio equipo con Ollama (https://ollama.com).
                       Usa los mismos prompts que la versión de OpenAI y SALIDA ESTRUCTURADA
                       (JSON schema con enum): el modelo solo puede devolver uno de los 23 temas
                       o uno de los 3 tonos. Modelo por defecto: qwen3.5:9b.
  * motor="palabras" → reglas por palabras clave (palabras_clave.py). Instantáneo, sin
                       descargas, funciona en Streamlit Cloud. Menos preciso.

Con Ollama, lo que el modelo no logre clasificar (timeout, respuesta inválida) se resuelve por
palabras clave y se informa como aviso: nunca se inventa un "Neutro" silencioso.
"""
import asyncio
import json
from typing import Callable, Dict, List, Optional, Sequence

import requests

from clasificador import (
    ESQUEMA_TEMA, ESQUEMA_TONO, SISTEMA_TEMA, TEXTO_MAX_TEMA, TEXTO_MAX_TONO,
    VOCEROS_POSITIVOS_DEFECTO, ErrorClasificador, _clave_texto, construir_sistema_tono,
    menciona_vocero,
)
from palabras_clave import tema_por_palabras_clave, tono_por_palabras_clave

OLLAMA_URL_DEFECTO = "http://localhost:11434"
# Orden de preferencia: el primero que esté descargado en Ollama es el que se usa.
OLLAMA_MODELOS_DEFECTO = ("qwen3.5:9b", "gemma4:e4b", "qwen3.5:4b", "qwen3:8b", "gemma3:12b")
MOTORES = ("ollama", "palabras")


class ClasificadorLocal:
    def __init__(
        self,
        marca: str,
        aliases: Optional[Sequence[str]] = None,
        motor: str = "ollama",
        modelo: Optional[str] = None,
        url: str = OLLAMA_URL_DEFECTO,
        concurrencia: int = 2,
        voceros_positivos: Optional[Sequence[str]] = None,
        timeout: float = 180.0,
        num_ctx: int = 8192,
    ):
        if motor not in MOTORES:
            raise ValueError(f"motor debe ser uno de {MOTORES}")
        self.motor = motor
        self.marca = marca.strip()
        self.aliases = [a.strip() for a in (aliases or []) if a.strip()]
        self.voceros = [v.strip() for v in (
            VOCEROS_POSITIVOS_DEFECTO if voceros_positivos is None else voceros_positivos
        ) if v and v.strip()]
        self.url = url.rstrip("/")
        self.cadena = [modelo] if modelo else list(OLLAMA_MODELOS_DEFECTO)
        self.concurrencia = max(1, concurrencia)
        self.timeout = timeout
        self.num_ctx = num_ctx
        self.modelo_activo: Optional[str] = "palabras clave" if motor == "palabras" else None
        self.errores: List[str] = []
        self.avisos: List[str] = []
        self.tokens_in = 0
        self.tokens_out = 0
        self.reintentos_429 = 0
        self.tonos_por_vocero = 0
        self._sistema_tono = construir_sistema_tono(self.marca, self.aliases, self.voceros)
        self._sesion: Optional[requests.Session] = None
        self._sin_think = False

    costo = 0.0   # sin API: no hay costo

    # ── infraestructura ──────────────────────────────────────────────────────
    async def _http(self, metodo: str, ruta: str, **kw) -> requests.Response:
        """HTTP en un hilo aparte para no bloquear el bucle asyncio (requests ya está en requirements)."""
        if self._sesion is None:
            self._sesion = requests.Session()
        return await asyncio.to_thread(self._sesion.request, metodo, self.url + ruta, timeout=self.timeout, **kw)

    async def cerrar(self) -> None:
        if self._sesion is not None:
            self._sesion.close()
            self._sesion = None

    async def _modelos_instalados(self) -> List[str]:
        try:
            r = await self._http("GET", "/api/tags")
            r.raise_for_status()
        except requests.RequestException as e:
            raise ErrorClasificador(
                f"No hay conexión con Ollama en {self.url}. Instálalo desde https://ollama.com, "
                f"ejecuta `ollama serve` y descarga un modelo (`ollama pull {self.cadena[0]}`). Detalle: {e}"
            ) from e
        return [m.get("name", "") for m in r.json().get("models", [])]

    @staticmethod
    def _coincide(pedido: str, instalado: str) -> bool:
        if ":" in pedido:
            return instalado == pedido
        return instalado.split(":")[0] == pedido or instalado == f"{pedido}:latest"

    async def verificar(self) -> str:
        """Comprueba que Ollama responda y que haya un modelo descargado."""
        if self.motor == "palabras":
            return self.modelo_activo
        instalados = await self._modelos_instalados()
        for pedido in self.cadena:
            for inst in instalados:
                if self._coincide(pedido, inst):
                    self.modelo_activo = inst
                    await self._json(SISTEMA_TEMA,
                                     "TÍTULO: Torneo de fútbol interfacultades\nRESUMEN: Más de 800 estudiantes participaron.",
                                     ESQUEMA_TEMA, "tema")
                    return inst
        raise ErrorClasificador(
            f"Ollama no tiene descargado ninguno de: {', '.join(self.cadena)}. "
            f"Ejecuta `ollama pull {self.cadena[0]}`. Instalados: {', '.join(instalados) or 'ninguno'}"
        )

    async def _json(self, sistema: str, usuario: str, esquema: dict, campo: str) -> str:
        payload = {
            "model": self.modelo_activo,
            "messages": [{"role": "system", "content": sistema}, {"role": "user", "content": usuario}],
            "format": esquema,                      # salida restringida al enum de la taxonomía
            "stream": False,
            "options": {"temperature": 0, "num_ctx": self.num_ctx},
        }
        if not self._sin_think:
            payload["think"] = False                # clasificación directa, sin razonamiento largo
        for _ in range(2):
            r = await self._http("POST", "/api/chat", json=payload)
            if r.status_code == 400 and "think" in r.text.lower() and "think" in payload:
                payload.pop("think")
                self._sin_think = True
                continue
            if r.status_code == 404:
                raise ErrorClasificador(f"Ollama no encuentra el modelo {self.modelo_activo}: {r.text}")
            r.raise_for_status()
            data = r.json()
            self.tokens_in += data.get("prompt_eval_count") or 0
            self.tokens_out += data.get("eval_count") or 0
            valor = json.loads(data["message"]["content"]).get(campo)
            if valor not in esquema["properties"][campo]["enum"]:
                raise ValueError(f"valor fuera de catálogo: {valor!r}")
            return valor
        raise ValueError("Ollama rechazó la petición")

    # ── lotes ────────────────────────────────────────────────────────────────
    async def _lote(self, titulos, resumenes, sistema, esquema, campo, max_txt,
                    on_progress: Optional[Callable[[int, int], None]], fijos: Dict[int, str]) -> List[str]:
        n = len(titulos)
        respaldo = tema_por_palabras_clave if campo == "tema" else tono_por_palabras_clave
        if self.motor == "palabras":
            res = [fijos[i] if i in fijos else respaldo(titulos[i], resumenes[i]) for i in range(n)]
            if on_progress:
                on_progress(n, n)
            return res

        claves = [_clave_texto(titulos[i], resumenes[i]) for i in range(n)]
        unicos: Dict[str, int] = {}
        for i, k in enumerate(claves):
            if i not in fijos:
                unicos.setdefault(k, i)
        resultados: Dict[str, str] = {}
        fallos: List[str] = []
        hechos = 0
        sem = asyncio.Semaphore(self.concurrencia)

        async def trabajar(k: str, i: int):
            nonlocal hechos
            async with sem:
                t, r = str(titulos[i] or ""), str(resumenes[i] or "")
                usuario = f"TÍTULO:\n{t[:300]}\n\nRESUMEN / CUERPO:\n{r[:max_txt]}"
                try:
                    resultados[k] = await self._json(sistema, usuario, esquema, campo)
                except ErrorClasificador:
                    raise
                except Exception as e:   # timeout, JSON inválido...: respaldo por palabras clave
                    try:
                        resultados[k] = await self._json(sistema, usuario, esquema, campo)
                    except ErrorClasificador:
                        raise
                    except Exception:
                        resultados[k] = respaldo(t, r)
                        fallos.append(f"fila {i + 2}: {type(e).__name__}: {e}")
                hechos += 1
                if on_progress:
                    on_progress(hechos, len(unicos))

        await asyncio.gather(*(trabajar(k, i) for k, i in unicos.items()))
        if fallos:
            self.avisos.append(
                f"{len(fallos)} {campo}(s) asignados por palabras clave porque Ollama no respondió:\n"
                + "\n".join(fallos[:50])
            )
        return [fijos[i] if i in fijos else resultados[claves[i]] for i in range(n)]

    async def clasificar_temas(self, titulos, resumenes, on_progress=None) -> List[str]:
        titulos, resumenes = list(titulos), list(resumenes)
        return await self._lote(titulos, resumenes, SISTEMA_TEMA, ESQUEMA_TEMA, "tema",
                                TEXTO_MAX_TEMA, on_progress, {})

    def tono_fijo(self, titulo: str, resumen: str) -> Optional[str]:
        return "Positivo" if menciona_vocero(titulo, resumen, self.voceros) else None

    async def clasificar_tonos(self, titulos, resumenes, on_progress=None) -> List[str]:
        titulos, resumenes = list(titulos), list(resumenes)
        fijos = {i: "Positivo" for i in range(len(titulos)) if self.tono_fijo(titulos[i], resumenes[i])}
        self.tonos_por_vocero += len(fijos)
        return await self._lote(titulos, resumenes, self._sistema_tono, ESQUEMA_TONO, "tono",
                                TEXTO_MAX_TONO, on_progress, fijos)
