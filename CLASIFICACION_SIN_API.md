# Clasificación de tema y tono sin API key

Opciones gratuitas y abiertas para clasificar las noticias (español de Colombia) en los
**23 temas** de `clasificador.py` y en tono Positivo / Negativo / Neutro, sin la API de OpenAI.
Estado a diciembre de 2026.

## Resumen: qué usar

| Opción | Precisión esperada | Costo / requisitos | En la app |
|---|---|---|---|
| **0. Model2Vec entrenado en Colab** (`colab/entrenar_model2vec.ipynb`) | Alta: aprende de sus noticias ya clasificadas y entiende sinónimos y contexto | Gratis. Se entrena en Colab con GPU; en la app solo usa numpy y **funciona en Streamlit Cloud** | Modo **"Solo Modelos PKL"**, con `modelos/*.pkl` |
| **1. LLM abierto local con Ollama** (Qwen3.5 9B, Gemma 4) | La más alta sin API: entiende contexto con los mismos prompts que GPT | Gratis. PC con ~8 GB de RAM (mejor con GPU). No funciona en Streamlit Cloud | Modo **"Local gratis (Ollama)"** |
| **2. Modelo propio entrenado con sus informes** (`entrenar_pkl.py`) | Alta si hay cientos de noticias por tema ya revisadas; imita las decisiones del equipo | Gratis, solo scikit-learn, milisegundos por noticia, funciona en Streamlit Cloud | Modo **"Solo Modelos PKL"** |
| **3. Palabras clave** (`palabras_clave.py`) | Media: acierta los casos claros y falla en los ambiguos u opinión | Gratis, instantáneo, sin descargas | Modo **"Palabras clave (sin IA)"** |
| 4. Zero-shot / embeddings (Hugging Face) | Media-alta para tema, más débil en tono | Gratis, descarga de 0,3–1,2 GB; necesita `torch` | No integrado (ver abajo) |

**Recomendación para Streamlit Cloud:** opción 0 (Model2Vec entrenado en Colab), con los `.pkl` guardados
en `modelos/`. Si la app corre en un equipo propio, Ollama con `qwen3.5:9b` también es una buena opción. Midan siempre
con `evaluar_motores.py` sobre un informe revisado antes de cambiar de motor.

---

## 0. Model2Vec entrenado en Colab (recomendado para Streamlit)

[Model2Vec](https://github.com/MinishLab/model2vec) parte de `minishlab/potion-multilingual-128M`, un
modelo de embeddings estáticos entrenado en 101 idiomas, y lo ajusta con sus noticias en la GPU de Colab.
El resultado es un `.pkl` que en la app solo necesita numpy, sin `torch` ni GPU, y clasifica miles de
noticias por segundo.

1. Abran [`colab/entrenar_model2vec.ipynb`](colab/entrenar_model2vec.ipynb) en Google Colab
   (*Archivo → Abrir cuaderno → GitHub*, o súbanlo).
2. Activen la GPU: *Entorno de ejecución → Cambiar tipo de entorno → GPU*.
3. *Entorno de ejecución → Ejecutar todo*. El notebook pide el `.xlsx` con las columnas de
   **resumen**, **tono** y **tema**; el **título** es opcional.
4. El notebook:
   - instala lo necesario en silencio y verifica la GPU;
   - detecta las columnas, normaliza las etiquetas (`negativo ` → `Negativo`, mayúsculas y tildes de los
     23 temas), elimina duplicados y separa entrenamiento, validación y prueba de forma estratificada;
   - prueba 16 configuraciones por modelo (4 en modo rápido) en la GPU, con barras de progreso, y elige la
     de mejor F1 macro en validación;
   - muestra la exactitud, el F1, el reporte por clase y la matriz de confusión sobre noticias no vistas;
   - reentrena con entrenamiento + prueba, comprime el modelo y descarga `modelo_tono.pkl` y `modelo_tema.pkl`.
5. Suban los dos archivos a la carpeta `modelos/` del repositorio. La app los detecta y propone el modo
   **"Solo Modelos PKL"**. También se pueden cargar en la app sin subirlos al repo.

**Tamaño:** GitHub acepta archivos de hasta 100 MB. Con la poda *latino* (por defecto) se eliminan los
tokens de alfabetos que no aparecen en noticias en español; si aun así un archivo pasa de 100 MB, el
notebook avisa. En ese caso, usen `GUARDAR_EN = "int8"` o `PODA_VOCABULARIO = "datos"`. El notebook
mide cuánta exactitud se pierde al comprimir (columna `exactitud_comprimido`).

Para modificar el notebook, editen `colab/construir_notebook.py` y regenérenlo con
`python colab/construir_notebook.py colab/entrenar_model2vec.ipynb`.

## 1. LLM local con Ollama

[Ollama](https://ollama.com) ejecuta modelos abiertos en su propio equipo. La app le envía el
mismo prompt que a GPT y un JSON schema con `enum` (los 23 temas / 3 tonos), así que el modelo
**solo puede responder una categoría válida**
([documentación de salidas estructuradas](https://docs.ollama.com/capabilities/structured-outputs)).

Modelos sugeridos (la app usa el primero que esté descargado, en este orden):

| Modelo | Tamaño en 4 bits | Comentario |
|---|---|---|
| `qwen3.5:9b` | ~6 GB | Opción por defecto: multilingüe y buen seguimiento de instrucciones y JSON |
| `gemma4:e4b` | ~5 GB | Alternativa de Google. Hay reportes de fallos con esquemas muy anidados; el nuestro es plano |
| `qwen3.5:4b` | ~3 GB | Para equipos con poca RAM; algo menos preciso |
| `qwen3:8b`, `gemma3:12b` | 5–8 GB | Generaciones anteriores, por si ya están instalados |

Si el equipo lo permite, un modelo más grande (por ejemplo `qwen3.5:27b` o `qwen3.5:35b`) suele
acertar más. Se fija con `OLLAMA_MODEL`.

### Instalación

```bash
# 1. Instalar Ollama (Windows/Mac: instalador en https://ollama.com/download)
curl -fsSL https://ollama.com/install.sh | sh
```

```bash
# 2. Descargar el modelo (una sola vez)
ollama pull qwen3.5:9b
```

```bash
# 3. Ejecutar la app en el mismo equipo y elegir "Local gratis (Ollama)"
streamlit run app.py
```

Configuración opcional en `.streamlit/secrets.toml`:

```toml
OLLAMA_MODEL = "qwen3.5:9b"           # forzar un modelo
OLLAMA_URL = "http://localhost:11434" # u otro servidor con Ollama
OLLAMA_CONCURRENCIA = 2               # súbala si configuró OLLAMA_NUM_PARALLEL y tiene GPU
```

Notas:
- Se usa `temperature: 0` y `think: false` (sin razonamiento largo) para que sea rápido y estable.
- Velocidad aproximada: con GPU, menos de 1 s por noticia; solo con CPU, varios segundos por noticia.
- Si Ollama no responde para alguna noticia, esa noticia se clasifica por palabras clave y la app
  muestra un aviso con las filas afectadas.
- La regla de voceros (p. ej. José Ismael Peña → Positivo) se aplica igual que con la API.

## 2. Modelo entrenado con sus propios informes (`entrenar_pkl.py`)

Los informes que la app ya generó con GPT, idealmente corregidos por el equipo, son datos
etiquetados. Con ellos se entrena un clasificador TF-IDF de palabras y caracteres más regresión
logística. Los n-gramas de caracteres toleran errores de tildes y variantes de palabras.

```bash
python entrenar_pkl.py informes/*.xlsx
```

```bash
# si las columnas corregidas por el equipo tienen otro nombre
python entrenar_pkl.py informes/*.xlsx --col-tema "Tema" --col-tono "Tono"
```

Genera `modelo_tema.pkl` y `modelo_tono.pkl`, y muestra la exactitud por validación cruzada y el
reporte por clase. Se cargan en la app con **"Solo Modelos PKL"**.

- Cuantos más ejemplos, mejor: idealmente más de 50 por tema. Los temas con pocas noticias se
  confundirán más.
- Si entrenan con etiquetas de GPT, el modelo copia también sus errores. Lo mejor es entrenar con
  informes revisados.
- Reentrenen cada mes o trimestre con los informes nuevos.

## 3. Palabras clave (`palabras_clave.py`)

Reemplaza el respaldo anterior, que tenía unas 5 palabras por tema, por un léxico ponderado con
términos colombianos (ICETEX, MinEducación, CNA, ESMAD/UNDMO, tropel, Consejo Superior
Universitario, Hospital Universitario Nacional, PAES/PEAMA, etc.):

- El título pesa ×3, el primer párrafo ×2 y el resto ×1. Las repeticiones se limitan para que un
  término repetido no domine.
- Las 5 categorías específicas reciben un bono. "Vida universitaria" solo gana si nada supera el umbral.
- El tono usa léxicos positivo y negativo orientados a la reputación institucional. Por ejemplo,
  "abre investigación" y "Procuraduría" cuentan como negativos, pero "investigación" sola no.
- Para ajustarlo, editen `LEXICO_TEMAS`, `LEXICO_TONO_POSITIVO` y `LEXICO_TONO_NEGATIVO`.

Es la opción menos precisa: no distingue bien, por ejemplo, a un profesor opinando sobre la
inflación ("Opinión y análisis experto") de una noticia institucional. Sirve como respaldo o para
un primer borrador rápido.

## 4. Otras opciones abiertas (no integradas)

Se dejaron fuera porque exigen instalar `torch` y descargar modelos desde Hugging Face, y no
superan a un LLM local ni a un modelo entrenado con sus datos:

- **Zero-shot NLI:** [`MoritzLaurer/bge-m3-zeroshot-v2.0`](https://huggingface.co/MoritzLaurer/bge-m3-zeroshot-v2.0)
  (parte de su entrenamiento es no comercial; revisen la licencia),
  [`Horizon-Labs/multilingual-zeroshot-large`](https://huggingface.co/Horizon-Labs/multilingual-zeroshot-large)
  y [`knowledgator/gliclass-multilang-ultra`](https://huggingface.co/knowledgator/gliclass-multilang-ultra).
  Clasifican con las descripciones de los temas, sin entrenar, pero con 23 categorías parecidas
  entre sí su precisión baja.
- **Embeddings + clasificador:** `Qwen/Qwen3-Embedding-0.6B`, `BAAI/bge-m3` o
  `microsoft/harrier-oss-v1-0.6b` (MIT), con una regresión logística o SetFit entrenada con sus
  informes. Puede superar a TF-IDF, pero requiere `sentence-transformers` y `torch`. Si el
  `.pkl` se queda corto, es el siguiente paso natural.
- **APIs con nivel gratuito** (Gemini, Groq, OpenRouter): no cuestan dinero, pero siguen
  necesitando una API key y tienen límites de uso. Por eso no cumplen el requisito de "sin API key".

## Cómo medir la precisión

```bash
python evaluar_motores.py informe_revisado.xlsx --motor palabras
```

```bash
python evaluar_motores.py informe_revisado.xlsx --motor ollama --modelo qwen3.5:9b --max 300
```

```bash
python evaluar_motores.py informe_revisado.xlsx --motor pkl --pkl modelo_tema.pkl
```

```bash
python evaluar_motores.py informe_revisado.xlsx --campo tono --motor ollama
```

El script muestra la exactitud frente a la columna de referencia y las confusiones más frecuentes.
Para evaluar un `.pkl`, usen un informe distinto a los de entrenamiento.

## Fuentes

- Ollama, salidas estructuradas: https://docs.ollama.com/capabilities/structured-outputs
- Comparativa Gemma 4 vs Qwen 3.5 (2026): https://codersera.com/blog/gemma-4-vs-qwen-3-5-comparison-2026/
- Modelos pequeños en 2026: https://www.labellerr.com/blog/best-small-language-models-under-10b-parameters/
- LLM locales en CPU (2026): https://www.popularai.org/p/best-cpu-only-local-llm-2026
- Embeddings abiertos (MTEB, 2026): https://www.premai.io/blog/best-embedding-models-for-rag-2026-ranked-by-mteb-score-cost-and-self-hosting/
- Zero-shot multilingüe: https://huggingface.co/Horizon-Labs/multilingual-zeroshot-large · https://huggingface.co/knowledgator/gliclass-multilang-ultra · https://huggingface.co/collections/MoritzLaurer/zeroshot-classifiers-6548b4ff407bb19ff5c3ad6f
