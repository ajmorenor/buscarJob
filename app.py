import asyncio
import io
import math
import os
import re
import smtplib
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from email.message import EmailMessage
from pathlib import Path
from typing import Optional

import pandas as pd
from dotenv import load_dotenv
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response
from google import genai
from google.genai import types
from jinja2 import Template
from jobspy import scrape_jobs
from pydantic import BaseModel
from pypdf import PdfReader
from weasyprint import HTML

load_dotenv()

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.8-flash")
GEMINI_FALLBACK_MODEL = os.getenv("GEMINI_FALLBACK_MODEL", "gemini-3.8-flash-lite")
SMTP_EMAIL = os.getenv("SMTP_EMAIL", "")
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD", "")

DB_PATH = "trabajos.db"
CVS_DIR = Path("cvs_generados")
CVS_DIR.mkdir(exist_ok=True)

client = (
    genai.Client(
        api_key=GEMINI_API_KEY,
        http_options=types.HttpOptions(timeout=30000),
    )
    if GEMINI_API_KEY
    else None
)

ultimo_evento = "Programador en espera de envíos."


# --- 1. Base de Datos SQLite (trabajos.db) ---
def init_db():
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS configuracion (
                clave TEXT PRIMARY KEY,
                valor TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS historial (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                nombre TEXT,
                cargo TEXT,
                empresa TEXT,
                email TEXT,
                linkedin TEXT,
                canal TEXT,
                estado TEXT,
                asunto TEXT,
                fecha TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cola_envios (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                nombre TEXT,
                cargo TEXT,
                empresa TEXT,
                email TEXT,
                linkedin TEXT,
                asunto TEXT,
                cuerpo TEXT,
                pdf_path TEXT,
                programado_para TEXT,
                estado TEXT DEFAULT 'Pendiente',
                detalle TEXT DEFAULT ''
            )
            """
        )
        conn.commit()


init_db()


def guardar_config(clave: str, valor: str):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "INSERT INTO configuracion (clave, valor) VALUES (?, ?) "
            "ON CONFLICT(clave) DO UPDATE SET valor = excluded.valor",
            (clave, valor),
        )
        conn.commit()


def obtener_config(clave: str, default: str = "") -> str:
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute("SELECT valor FROM configuracion WHERE clave = ?", (clave,)).fetchone()
        return row[0] if row else default


def registrar_historial(nombre: str, cargo: str, empresa: str, email: str, url: str, canal: str, estado: str, asunto: str = ""):
    fecha = datetime.now().strftime("%Y-%m-%d %H:%M")
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            INSERT INTO historial (nombre, cargo, empresa, email, linkedin, canal, estado, asunto, fecha)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (nombre, cargo, empresa, email, url, canal, estado, asunto, fecha),
        )
        conn.commit()


def ya_contactado(email: str, url: str, cargo: str, empresa: str) -> bool:
    with sqlite3.connect(DB_PATH) as conn:
        if email:
            if conn.execute("SELECT 1 FROM historial WHERE lower(email) = lower(?) LIMIT 1", (email,)).fetchone():
                return True
            if conn.execute("SELECT 1 FROM cola_envios WHERE lower(email) = lower(?) AND estado = 'Pendiente' LIMIT 1", (email,)).fetchone():
                return True
        if url:
            if conn.execute("SELECT 1 FROM historial WHERE lower(linkedin) = lower(?) LIMIT 1", (url,)).fetchone():
                return True
        row = conn.execute(
            "SELECT 1 FROM historial WHERE lower(cargo) = lower(?) AND lower(empresa) = lower(?) LIMIT 1",
            (cargo, empresa),
        ).fetchone()
        return bool(row)


def correos_enviados_hoy() -> int:
    hoy = datetime.now().strftime("%Y-%m-%d")
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT COUNT(*) FROM historial WHERE canal = 'Correo' AND fecha LIKE ?",
            (f"{hoy}%",),
        ).fetchone()
        return row[0] if row else 0


# --- 2. Worker en segundo plano para la cola programada ---
def enviar_email_smtp(destinatario: str, asunto: str, cuerpo: str, pdf_bytes: bytes, nombre_pdf: str):
    if not SMTP_EMAIL or not SMTP_PASSWORD:
        raise RuntimeError("Configura SMTP_EMAIL y SMTP_PASSWORD en el archivo .env")

    msg = EmailMessage()
    msg["Subject"] = asunto
    msg["From"] = SMTP_EMAIL
    msg["To"] = destinatario
    msg.set_content(cuerpo)
    msg.add_attachment(pdf_bytes, maintype="application", subtype="pdf", filename=f"{nombre_pdf}.pdf")

    with smtplib.SMTP_SSL("smtp.gmail.com", 465) as smtp:
        smtp.login(SMTP_EMAIL, SMTP_PASSWORD)
        smtp.send_message(msg)


async def worker_cola_envios():
    global ultimo_evento
    while True:
        try:
            ahora = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            with sqlite3.connect(DB_PATH) as conn:
                conn.row_factory = sqlite3.Row
                pendiente = conn.execute(
                    """
                    SELECT * FROM cola_envios
                    WHERE estado = 'Pendiente' AND programado_para <= ?
                    ORDER BY programado_para ASC
                    LIMIT 1
                    """,
                    (ahora,),
                ).fetchone()

            if pendiente:
                item = dict(pendiente)
                try:
                    pdf_file = Path(item["pdf_path"])
                    if not pdf_file.exists():
                        raise FileNotFoundError(f"No se encontró el PDF adaptado: {item['pdf_path']}")

                    pdf_bytes = pdf_file.read_bytes()
                    nombre_pdf = f"CV_ATS_{re.sub(r'[^a-zA-Z0-9_-]', '_', item['empresa'])}"

                    await asyncio.to_thread(
                        enviar_email_smtp,
                        item["email"],
                        item["asunto"],
                        item["cuerpo"],
                        pdf_bytes,
                        nombre_pdf,
                    )

                    hora_envio = datetime.now().strftime("%H:%M:%S")
                    with sqlite3.connect(DB_PATH) as conn:
                        conn.execute(
                            "UPDATE cola_envios SET estado = 'Enviado', detalle = ? WHERE id = ?",
                            (f"Enviado a las {hora_envio}", item["id"]),
                        )
                        conn.commit()

                    registrar_historial(
                        item["nombre"],
                        item["cargo"],
                        item["empresa"],
                        item["email"],
                        item["linkedin"] or "",
                        "Correo",
                        "Enviado",
                        item["asunto"],
                    )
                    ultimo_evento = f"[{hora_envio}] Correo enviado a {item['empresa']} ({item['email']})."
                except Exception as e:
                    with sqlite3.connect(DB_PATH) as conn:
                        conn.execute(
                            "UPDATE cola_envios SET estado = 'Error', detalle = ? WHERE id = ?",
                            (str(e)[:200], item["id"]),
                        )
                        conn.commit()
                    ultimo_evento = f"Error al enviar a {item['email']}: {str(e)}"
        except Exception as e:
            ultimo_evento = f"Error en el programador: {str(e)}"

        await asyncio.sleep(15)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(worker_cola_envios())
    yield
    task.cancel()


app = FastAPI(title="Buscador de Vacantes + ATS", lifespan=lifespan)


# --- 3. Esquemas Pydantic ---
class CategoriaHabilidad(BaseModel):
    categoria: str
    items: list[str]


class Experiencia(BaseModel):
    cargo: str
    empresa: str
    ubicacion: str
    fechas: str
    logros: list[str]


class Educacion(BaseModel):
    titulo: str
    institucion: str
    fechas: str


class CVAdaptado(BaseModel):
    nombre: str
    titular: str
    ubicacion: str
    email: str
    telefono: str
    linkedin: Optional[str] = ""
    github: Optional[str] = ""
    web: Optional[str] = ""
    resumen: str
    habilidades: list[CategoriaHabilidad]
    experiencia: list[Experiencia]
    educacion: list[Educacion]


class PlantillaCorreoCampana(BaseModel):
    asunto_correo: str
    cuerpo_correo: str


class AnalisisATS(BaseModel):
    porcentaje_match: int
    palabras_clave_presentes: list[str]
    palabras_clave_faltantes: list[str]
    recomendacion_breve: str


class BusquedaVacantesReq(BaseModel):
    busqueda: str
    ubicacion: Optional[str] = "Remote"
    portales: list[str] = ["linkedin", "indeed", "google"]
    solo_remoto: bool = True
    cantidad: int = 15
    horas_antiguedad: Optional[float] = None


class PrepararCampanaReq(BaseModel):
    busqueda: str
    ubicacion: Optional[str] = ""
    usar_alternativo: bool = False


class ContactoProgramar(BaseModel):
    nombre: str
    cargo: str
    empresa: str
    email: str
    url: Optional[str] = ""


class ProgramarEnviosReq(BaseModel):
    contactos: list[ContactoProgramar]
    asunto_base: str
    cuerpo_base: str
    pdf_path: str
    dias: int = 3
    hora_inicio: str = "09:00"
    intervalo_minutos: int = 5


class RegistroPortalReq(BaseModel):
    cargo: str
    empresa: str
    portal: str
    url: str


class ActualizarEstadoReq(BaseModel):
    estado: str


# --- 4. Plantilla HTML limpia para filtros ATS ---
ATS_HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<style>
  @page { size: letter; margin: 1.4cm 1.6cm; }
  body { font-family: Arial, Helvetica, sans-serif; font-size: 10pt; line-height: 1.4; color: #1a1a1a; margin: 0; }
  header { border-bottom: 1.5px solid #1a1a1a; padding-bottom: 8px; margin-bottom: 12px; }
  h1 { font-size: 18pt; margin: 0 0 4px 0; letter-spacing: 0.5px; text-transform: uppercase; }
  .headline { font-size: 11pt; font-weight: bold; color: #333; margin-bottom: 4px; }
  .contact { font-size: 9pt; color: #444; }
  h2 { font-size: 11pt; text-transform: uppercase; border-bottom: 1px solid #ccc; padding-bottom: 2px; margin: 14px 0 6px 0; letter-spacing: 0.5px; }
  .summary { margin: 0 0 8px 0; }
  .skills-group { margin-bottom: 4px; }
  .job { margin-bottom: 10px; page-break-inside: avoid; }
  .job-header { display: flex; justify-content: space-between; font-weight: bold; }
  .job-company { font-style: italic; color: #333; margin-bottom: 3px; }
  ul { margin: 4px 0 0 0; padding-left: 18px; }
  li { margin-bottom: 3px; }
</style>
</head>
<body>
  <header>
    <h1>{{ nombre }}</h1>
    <div class="headline">{{ titular }}</div>
    <div class="contact">
      {{ ubicacion }} | {{ email }} | {{ telefono }}
      {% if linkedin %} | {{ linkedin }}{% endif %}
      {% if github %} | {{ github }}{% endif %}
      {% if web %} | {{ web }}{% endif %}
    </div>
  </header>
  <section>
    <h2>Perfil Profesional</h2>
    <p class="summary">{{ resumen }}</p>
  </section>
  <section>
    <h2>Habilidades Técnicas</h2>
    {% for grupo in habilidades %}
      <div class="skills-group"><strong>{{ grupo.categoria }}:</strong> {{ grupo['items'] | join(", ") }}</div>
    {% endfor %}
  </section>
  <section>
    <h2>Experiencia Profesional</h2>
    {% for exp in experiencia %}
      <div class="job">
        <div class="job-header"><span>{{ exp.cargo }}</span><span>{{ exp.fechas }}</span></div>
        <div class="job-company">{{ exp.empresa }} — {{ exp.ubicacion }}</div>
        <ul>
          {% for logro in exp.logros %}<li>{{ logro }}</li>{% endfor %}
        </ul>
      </div>
    {% endfor %}
  </section>
  <section>
    <h2>Educación</h2>
    {% for edu in educacion %}
      <div class="job">
        <div class="job-header"><span>{{ edu.titulo }}</span><span>{{ edu.fechas }}</span></div>
        <div class="job-company">{{ edu.institucion }}</div>
      </div>
    {% endfor %}
  </section>
</body>
</html>
"""

SYSTEM_PROMPT_CV = """
Eres un especialista en optimización de CVs para sistemas ATS.
REGLAS ESTRICTAS:
1. CERO INVENCIONES: Nunca inventes empresas, fechas, cargos, tecnologías ni métricas que no existan en el CV original.
2. REORDENAMIENTO: Prioriza habilidades y logros más relevantes para los cargos y aptitudes indicados.
3. PALABRAS CLAVE: Usa las palabras clave naturales de la búsqueda SOLO si el candidato tiene esa experiencia.
4. IDIOMA: Responde en español, salvo que la descripción del cargo esté completamente en inglés.
"""

SYSTEM_PROMPT_CORREO_CAMPANA = """
Eres un experto en candidaturas en tecnología.
Redacta una plantilla de correo breve (4 a 5 líneas) y conversacional basada en el CV del candidato y el puesto buscado.
REGLAS OBLIGATORIAS:
1. El cuerpo del correo DEBE comenzar en la primera línea haciendo referencia explícita a {empresa}. Ejemplo: "Hola equipo de {empresa}, vi su búsqueda para {cargo} y..."
2. Conecta la experiencia real del CV con el puesto y menciona que adjuntas tu CV adaptado.
3. El asunto debe ser corto (máx 7 palabras) y sin palabras de spam.
"""

SYSTEM_PROMPT_ATS = """
Eres un auditor de sistemas ATS (Applicant Tracking Systems).
Compara el CV del candidato contra la descripción del cargo y devuelve:
- porcentaje_match: número entero de 0 a 100 basado en coincidencia real de stack, experiencia y requisitos.
- palabras_clave_presentes: lista de requisitos/tecnologías clave del cargo que SÍ están en el CV.
- palabras_clave_faltantes: lista de requisitos/tecnologías clave del cargo que NO aparecen en el CV.
- recomendacion_breve: consejo directo en 1 o 2 frases sobre si conviene postular o qué destacar.
"""


# --- 5. Funciones Auxiliares ---
def verificar_gemini():
    if not client:
        raise HTTPException(status_code=500, detail="Falta GEMINI_API_KEY en el archivo .env")


def llamar_gemini_con_reintento(
    contents: str,
    config: types.GenerateContentConfig,
    modelo_especifico: Optional[str] = None,
):
    verificar_gemini()
    if modelo_especifico:
        modelos = [modelo_especifico]
    else:
        modelos = [GEMINI_MODEL]
        if GEMINI_FALLBACK_MODEL and GEMINI_FALLBACK_MODEL != GEMINI_MODEL:
            modelos.append(GEMINI_FALLBACK_MODEL)

    intentos = 1 if modelo_especifico else 2
    ultimo_error = None
    for modelo in modelos:
        for intento in range(intentos):
            try:
                print(f"[Gemini] Intentando con {modelo} (intento {intento + 1})...", flush=True)
                res = client.models.generate_content(
                    model=modelo,
                    contents=contents,
                    config=config,
                )
                print(f"[Gemini] Respuesta OK de {modelo}.", flush=True)
                return res
            except Exception as e:
                ultimo_error = e
                err_txt = str(e)
                print(f"[Gemini] Fallo con {modelo}: {err_txt[:150]}", flush=True)
                if "503" in err_txt or "UNAVAILABLE" in err_txt or "429" in err_txt:
                    time.sleep(2)
                    continue
                raise
    raise ultimo_error


def limpiar_val(val) -> str:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return ""
    return str(val).strip()


def extraer_email_texto(emails_col, descripcion: str) -> str:
    col = limpiar_val(emails_col)
    if col and "@" in col:
        return col.split(",")[0].strip()
    match = re.search(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}", descripcion or "")
    return match.group(0) if match else ""


async def extraer_texto_cv(cv_archivo: Optional[UploadFile], cv_texto: Optional[str]) -> str:
    if cv_archivo and cv_archivo.filename:
        contenido = await cv_archivo.read()
        if cv_archivo.filename.lower().endswith(".pdf"):
            reader = PdfReader(io.BytesIO(contenido))
            return "\n".join(page.extract_text() or "" for page in reader.pages).strip()
        return contenido.decode("utf-8", errors="ignore").strip()
    if cv_texto and cv_texto.strip():
        return cv_texto.strip()
    guardado = obtener_config("cv_maestro", "")
    if guardado.strip():
        return guardado.strip()
    raise HTTPException(status_code=400, detail="Primero guarda tu CV Maestro en la pestaña '3. Historial y CV Maestro'.")


def generar_pdf_adaptado(texto_cv: str, contexto_cargo: str, modelo_especifico: Optional[str] = None) -> bytes:
    prompt = f"### CV ORIGINAL:\n{texto_cv}\n\n### CRITERIOS DE BÚSQUEDA / CARGO OBJETIVO:\n{contexto_cargo}"
    response = llamar_gemini_con_reintento(
        contents=prompt,
        config=types.GenerateContentConfig(
            system_instruction=SYSTEM_PROMPT_CV,
            response_mime_type="application/json",
            response_schema=CVAdaptado,
            temperature=0.2,
        ),
        modelo_especifico=modelo_especifico,
    )
    cv_adaptado = CVAdaptado.model_validate_json(response.text)
    html_renderizado = Template(ATS_HTML_TEMPLATE).render(**cv_adaptado.model_dump())
    return HTML(string=html_renderizado).write_pdf()


def generar_plantilla_correo(texto_cv: str, busqueda: str, modelo_especifico: Optional[str] = None) -> PlantillaCorreoCampana:
    prompt = f"### CV DEL CANDIDATO:\n{texto_cv}\n\n### BÚSQUEDA / PUESTO OBJETIVO:\n{busqueda}"
    response = llamar_gemini_con_reintento(
        contents=prompt,
        config=types.GenerateContentConfig(
            system_instruction=SYSTEM_PROMPT_CORREO_CAMPANA,
            response_mime_type="application/json",
            response_schema=PlantillaCorreoCampana,
            temperature=0.4,
        ),
        modelo_especifico=modelo_especifico,
    )
    return PlantillaCorreoCampana.model_validate_json(response.text)


def personalizar_cuerpo_empresa(cuerpo_base: str, cargo: str, empresa: str) -> str:
    cuerpo = cuerpo_base.replace("{empresa}", empresa).replace("{cargo}", cargo)
    if empresa.lower() not in cuerpo[:120].lower():
        cuerpo = f"Hola equipo de {empresa},\n\n{cuerpo}"
    return cuerpo


def ejecutar_jobspy(req: BusquedaVacantesReq):
    sitios = [s for s in req.portales if s in ("linkedin", "indeed", "google", "glassdoor")]
    if not sitios:
        sitios = ["linkedin", "indeed"]

    kwargs = dict(
        site_name=sitios,
        search_term=req.busqueda.strip(),
        google_search_term=f"{req.busqueda.strip()} {req.ubicacion or ''} jobs",
        location=(req.ubicacion or "Remote").strip(),
        results_wanted=min(max(req.cantidad, 1), 25),
        is_remote=req.solo_remoto,
        linkedin_fetch_description=False,
    )
    if req.horas_antiguedad is not None and req.horas_antiguedad > 0:
        kwargs["hours_old"] = max(1, math.ceil(req.horas_antiguedad))

    return scrape_jobs(**kwargs)


# --- 6. Endpoints de API ---
@app.get("/cv-maestro")
async def get_cv_maestro():
    return JSONResponse({"cv_maestro": obtener_config("cv_maestro", "")})


@app.post("/cv-maestro")
async def save_cv_maestro(cv_texto: Optional[str] = Form(None), cv_archivo: Optional[UploadFile] = File(None)):
    texto = await extraer_texto_cv(cv_archivo, cv_texto)
    guardar_config("cv_maestro", texto)
    return JSONResponse({"status": "ok", "longitud": len(texto), "cv_maestro": texto})


@app.post("/buscar-vacantes")
async def buscar_vacantes(req: BusquedaVacantesReq):
    try:
        df = await asyncio.to_thread(ejecutar_jobspy, req)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error al buscar vacantes: {str(e)}")

    vacantes = []
    if df is not None and not df.empty:
        for _, row in df.iterrows():
            cargo = limpiar_val(row.get("title")) or "Sin título"
            empresa = limpiar_val(row.get("company")) or "Empresa confidencial"
            portal = limpiar_val(row.get("site")).capitalize() or "Portal"
            ubicacion = limpiar_val(row.get("location")) or "Remoto"
            url = limpiar_val(row.get("job_url"))
            desc = limpiar_val(row.get("description"))
            email = extraer_email_texto(row.get("emails"), desc)

            vacantes.append({
                "cargo": cargo,
                "empresa": empresa,
                "portal": portal,
                "ubicacion": ubicacion,
                "url": url,
                "email": email,
                "descripcion": desc[:4000],
                "duplicado": ya_contactado(email, url, cargo, empresa),
            })

    return JSONResponse({"vacantes": vacantes})


@app.post("/preparar-campana")
async def preparar_campana(req: PrepararCampanaReq):
    texto_cv = obtener_config("cv_maestro", "")
    if not texto_cv.strip():
        raise HTTPException(status_code=400, detail="Primero guarda tu CV Maestro en la pestaña '3. Historial y CV Maestro'.")

    contexto_busqueda = f"Puesto / Stack buscado: {req.busqueda}. Ubicación: {req.ubicacion or 'Remoto'}."
    modelo_objetivo = GEMINI_FALLBACK_MODEL if req.usar_alternativo else GEMINI_MODEL

    try:
        print(f"[Campaña] 1/3 Adaptando CV y generando PDF ({modelo_objetivo})...", flush=True)
        pdf_bytes = await asyncio.to_thread(generar_pdf_adaptado, texto_cv, contexto_busqueda, modelo_objetivo)
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        pdf_name = f"CV_ATS_Busqueda_{stamp}.pdf"
        pdf_path = CVS_DIR / pdf_name
        pdf_path.write_bytes(pdf_bytes)
        print(f"[Campaña] 2/3 PDF guardado ({len(pdf_bytes)} bytes). Redactando correo...", flush=True)

        plantilla = await asyncio.to_thread(generar_plantilla_correo, texto_cv, req.busqueda, modelo_objetivo)
        print("[Campaña] 3/3 Plantilla lista. Enviando respuesta al navegador.", flush=True)

        return JSONResponse({
            "pdf_path": str(pdf_path),
            "pdf_name": pdf_name,
            "asunto_correo": plantilla.asunto_correo,
            "cuerpo_correo": plantilla.cuerpo_correo,
        })
    except HTTPException:
        raise
    except Exception as e:
        print(f"[Campaña] ERROR: {str(e)}", flush=True)
        raise HTTPException(status_code=500, detail=f"Error con modelo {modelo_objetivo}: {str(e)}")


@app.get("/descargar-pdf-campana/{pdf_name}")
async def descargar_pdf_campana(pdf_name: str):
    ruta = CVS_DIR / Path(pdf_name).name
    if not ruta.exists():
        raise HTTPException(status_code=404, detail="PDF no encontrado.")
    return FileResponse(path=str(ruta), media_type="application/pdf", filename=ruta.name)


@app.post("/programar-envios")
async def programar_envios(req: ProgramarEnviosReq):
    global ultimo_evento
    if not req.contactos:
        raise HTTPException(status_code=400, detail="Selecciona al menos una vacante con correo electrónico.")
    if not Path(req.pdf_path).exists():
        raise HTTPException(status_code=400, detail="Primero adapta el CV para esta búsqueda.")

    dias = max(1, req.dias)
    por_dia = math.ceil(len(req.contactos) / dias)

    try:
        hora, minuto = map(int, req.hora_inicio.split(":"))
    except ValueError:
        raise HTTPException(status_code=400, detail="Formato de hora inválido. Usa HH:MM.")

    ahora = datetime.now()
    inicio_base = ahora.replace(hour=hora, minute=minuto, second=0, microsecond=0)
    if inicio_base < ahora:
        inicio_base += timedelta(days=1)

    programados = 0
    with sqlite3.connect(DB_PATH) as conn:
        for idx, c in enumerate(req.contactos):
            if not c.email or "@" not in c.email:
                continue
            dia_offset = idx // por_dia
            slot_en_dia = idx % por_dia
            fecha_envio = inicio_base + timedelta(days=dia_offset, minutes=slot_en_dia * req.intervalo_minutos)

            asunto_final = req.asunto_base.replace("{empresa}", c.empresa).replace("{cargo}", c.cargo)
            cuerpo_final = personalizar_cuerpo_empresa(req.cuerpo_base, c.cargo, c.empresa)

            conn.execute(
                """
                INSERT INTO cola_envios (nombre, cargo, empresa, email, linkedin, asunto, cuerpo, pdf_path, programado_para, estado, detalle)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'Pendiente', 'Programado')
                """,
                (
                    c.nombre,
                    c.cargo,
                    c.empresa,
                    c.email,
                    c.url or "",
                    asunto_final,
                    cuerpo_final,
                    req.pdf_path,
                    fecha_envio.strftime("%Y-%m-%d %H:%M:%S"),
                ),
            )
            programados += 1
        conn.commit()

    ultimo_evento = f"Se programaron {programados} correos en {dias} día(s) ({por_dia}/día) iniciando el {inicio_base.strftime('%Y-%m-%d a las %H:%M')}."
    return JSONResponse({"status": "ok", "programados": programados, "por_dia": por_dia, "mensaje": ultimo_evento})


@app.get("/cola-envios")
async def get_cola_envios():
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM cola_envios ORDER BY programado_para ASC LIMIT 200").fetchall()
    return JSONResponse({
        "cola": [dict(r) for r in rows],
        "ultimo_evento": ultimo_evento,
        "enviados_hoy": correos_enviados_hoy(),
    })


@app.delete("/cola-envios")
async def cancelar_cola_pendiente():
    global ultimo_evento
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("DELETE FROM cola_envios WHERE estado = 'Pendiente'")
        conn.commit()
    ultimo_evento = "Se cancelaron todos los envíos pendientes en cola."
    return JSONResponse({"status": "ok"})


@app.post("/registrar-portal")
async def registrar_portal_endpoint(req: RegistroPortalReq):
    if not ya_contactado("", req.url, req.cargo, req.empresa):
        registrar_historial("Reclutador", req.cargo, req.empresa, "", req.url, req.portal, "Postulado", req.cargo)
    return JSONResponse({"status": "ok"})


@app.get("/historial")
async def get_historial():
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM historial ORDER BY id DESC LIMIT 200").fetchall()
    return JSONResponse({"historial": [dict(r) for r in rows], "enviados_hoy": correos_enviados_hoy()})


@app.patch("/historial/{item_id}")
async def update_estado_historial(item_id: int, req: ActualizarEstadoReq):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("UPDATE historial SET estado = ? WHERE id = ?", (req.estado, item_id))
        conn.commit()
    return JSONResponse({"status": "ok"})


@app.post("/analizar-ats")
async def analizar_ats_endpoint(
    descripcion_cargo: str = Form(...),
    cv_texto: Optional[str] = Form(None),
    cv_archivo: Optional[UploadFile] = File(None),
):
    texto_cv = await extraer_texto_cv(cv_archivo, cv_texto)
    prompt = f"### CV DEL CANDIDATO:\n{texto_cv}\n\n### DESCRIPCIÓN DEL CARGO:\n{descripcion_cargo}"
    try:
        response = await asyncio.to_thread(
            llamar_gemini_con_reintento,
            prompt,
            types.GenerateContentConfig(
                system_instruction=SYSTEM_PROMPT_ATS,
                response_mime_type="application/json",
                response_schema=AnalisisATS,
                temperature=0.1,
            ),
        )
        return JSONResponse(AnalisisATS.model_validate_json(response.text).model_dump())
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error al analizar ATS: {str(e)}")


@app.post("/adaptar-cv")
async def adaptar_cv_endpoint(
    descripcion_cargo: str = Form(...),
    cv_texto: Optional[str] = Form(None),
    cv_archivo: Optional[UploadFile] = File(None),
    nombre_archivo: Optional[str] = Form("CV_Adaptado_ATS"),
):
    texto_cv = await extraer_texto_cv(cv_archivo, cv_texto)
    try:
        pdf_bytes = await asyncio.to_thread(generar_pdf_adaptado, texto_cv, descripcion_cargo)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error al adaptar CV: {str(e)}")

    nombre_limpio = (nombre_archivo or "CV_Adaptado_ATS").strip().removesuffix(".pdf")
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={"Content-Disposition": f'attachment; filename="{nombre_limpio}.pdf"'},
    )


# --- 7. Interfaz Web Unificada ---
UI_HTML = """
<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Buscador de Vacantes + ATS — trabajos.db</title>
<style>
  * { box-sizing: border-box; }
  body { font-family: system-ui, -apple-system, sans-serif; max-width: 1060px; margin: 24px auto; padding: 0 16px; color: #1f2937; background: #f3f4f6; }
  nav { display: flex; gap: 8px; margin-bottom: 18px; }
  .tab-btn { flex: 1; padding: 12px; border: none; border-radius: 8px; font-weight: 600; cursor: pointer; background: #e5e7eb; color: #374151; font-size: 0.92rem; }
  .tab-btn.active { background: #111827; color: #fff; }
  .card { background: #fff; padding: 22px; border-radius: 10px; box-shadow: 0 2px 8px rgba(0,0,0,0.06); margin-bottom: 16px; }
  .hidden { display: none; }
  h2 { margin-top: 0; font-size: 1.18rem; }
  label { display: block; font-weight: 600; margin: 12px 0 5px; font-size: 0.88rem; }
  input[type="text"], input[type="number"], input[type="time"], input[type="file"], textarea, select {
    width: 100%; padding: 9px; border: 1px solid #d1d5db; border-radius: 6px; font-family: inherit; font-size: 0.92rem;
  }
  textarea { min-height: 115px; resize: vertical; }
  .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
  .grid-3 { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 12px; }
  .checks-inline { display: flex; gap: 16px; align-items: center; margin-top: 10px; flex-wrap: wrap; }
  .checks-inline label { display: flex; align-items: center; gap: 6px; margin: 0; font-weight: 500; cursor: pointer; }
  button.primary { margin-top: 14px; padding: 10px 16px; background: #111827; color: #fff; border: none; border-radius: 6px; font-weight: 600; cursor: pointer; }
  button.secondary { padding: 7px 12px; background: #2563eb; color: #fff; border: none; border-radius: 6px; font-weight: 600; cursor: pointer; font-size: 0.83rem; }
  button.success { padding: 10px 16px; background: #059669; color: #fff; border: none; border-radius: 6px; font-weight: 600; cursor: pointer; font-size: 0.9rem; }
  button.danger { padding: 8px 12px; background: #dc2626; color: #fff; border: none; border-radius: 6px; font-weight: 600; cursor: pointer; font-size: 0.85rem; }
  button:disabled { opacity: 0.55; cursor: wait; }
  .contact-row { display: flex; justify-content: space-between; align-items: center; border: 1px solid #e5e7eb; border-radius: 8px; padding: 12px 14px; margin-top: 8px; background: #fafafa; gap: 10px; flex-wrap: wrap; }
  .contact-left { display: flex; align-items: flex-start; gap: 10px; flex: 1; min-width: 260px; }
  .contact-left input[type="checkbox"] { width: 18px; height: 18px; margin-top: 3px; }
  .badge-dup { background: #fef3c7; color: #92400e; padding: 2px 8px; border-radius: 10px; font-size: 0.75rem; font-weight: 700; }
  .badge-portal { background: #e0e7ff; color: #3730a3; padding: 2px 8px; border-radius: 10px; font-size: 0.75rem; font-weight: 700; }
  .badge-ok { background: #dcfce7; color: #166534; padding: 2px 8px; border-radius: 10px; font-size: 0.76rem; font-weight: 700; }
  .badge-err { background: #fee2e2; color: #991b1b; padding: 2px 8px; border-radius: 10px; font-size: 0.76rem; font-weight: 700; }
  .badge-pend { background: #dbeafe; color: #1e40af; padding: 2px 8px; border-radius: 10px; font-size: 0.76rem; font-weight: 700; }
  .panel-campana { background: #f8fafc; border: 1px solid #cbd5e1; border-radius: 8px; padding: 18px; margin-top: 16px; }
  .live-bar { background: #eef2ff; border: 1px solid #c7d2fe; padding: 12px 16px; border-radius: 8px; margin-bottom: 16px; font-size: 0.9rem; font-weight: 600; color: #1e3a8a; }
  .status { margin-top: 10px; font-size: 0.9rem; font-weight: 600; }
  .actions { display: flex; gap: 8px; margin-top: 12px; flex-wrap: wrap; align-items: center; }
  .ats-box { background: #f8fafc; border: 1px solid #cbd5e1; border-radius: 8px; padding: 16px; margin-top: 14px; }
  .score-num { font-size: 2rem; font-weight: 800; }
  .kw-pill { display: inline-block; padding: 3px 9px; border-radius: 12px; font-size: 0.8rem; margin: 3px 3px 0 0; }
  .kw-ok { background: #dcfce7; color: #166534; }
  .kw-miss { background: #fee2e2; color: #991b1b; }
  table { width: 100%; border-collapse: collapse; margin-top: 10px; font-size: 0.86rem; }
  th, td { border-bottom: 1px solid #e5e7eb; padding: 8px; text-align: left; }
  th { background: #f9fafb; font-weight: 700; }
</style>
</head>
<body>

  <div class="live-bar" id="liveBar">Estado del programador: cargando...</div>

  <nav>
    <button class="tab-btn active" onclick="switchTab('vacantes', this)">1. Buscar Vacantes (LinkedIn / Indeed / Google)</button>
    <button class="tab-btn" onclick="switchTab('ats', this)">2. Adaptar CV y Score ATS</button>
    <button class="tab-btn" onclick="switchTab('historial', this); cargarHistorial();">3. Historial y CV Maestro</button>
  </nav>

  <!-- PESTAÑA 1: BUSCAR VACANTES + ADAPTAR CV + PROGRAMADOR -->
  <div id="tab-vacantes">
    <div class="card">
      <h2>Paso 1: Buscar vacantes activas</h2>
      <div class="grid-2">
        <div>
          <label>Cargo o Stack a buscar *</label>
          <input type="text" id="busqueda" value="Full Stack Developer Python">
        </div>
        <div>
          <label>Ubicación (ej: Remote, Spain, LATAM, USA)</label>
          <input type="text" id="ubicacion" value="Remote">
        </div>
      </div>
      <div class="grid-2">
        <div>
          <label>Portales a consultar:</label>
          <div class="checks-inline">
            <label><input type="checkbox" class="chk-portal" value="linkedin" checked> LinkedIn</label>
            <label><input type="checkbox" class="chk-portal" value="indeed" checked> Indeed</label>
            <label><input type="checkbox" class="chk-portal" value="google" checked> Google Jobs (incl. Computrabajo)</label>
          </div>
        </div>
        <div class="grid-2">
          <div>
            <label>Cantidad (máx 25)</label>
            <input type="number" id="cantidad" value="15" min="1" max="25">
          </div>
          <div>
            <label>Modalidad</label>
            <div class="checks-inline">
              <label><input type="checkbox" id="soloRemoto" checked> Solo Remoto</label>
            </div>
          </div>
        </div>
      </div>
      <div class="grid-3">
        <div>
          <label>Tiempo de publicación — Días (1 a 30)</label>
          <select id="antDias">
            <option value="" selected></option>
          </select>
        </div>
        <div>
          <label>Tiempo de publicación — Horas (1 a 23)</label>
          <select id="antHoras">
            <option value="" selected></option>
          </select>
        </div>
        <div>
          <label>Tiempo de publicación — Minutos (1 a 59)</label>
          <select id="antMinutos">
            <option value="" selected></option>
          </select>
        </div>
      </div>
      <button class="primary" id="btnBuscar" onclick="buscarYPreparar()">Buscar vacantes y adaptar CV Maestro a esta búsqueda</button>
      <div id="busquedaStatus" class="status"></div>

      <!-- Paso 2: CV Adaptado + Correo Editable + Programación -->
      <div id="panelCampana" class="panel-campana hidden">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px;">
          <h2 style="margin:0;">Paso 2: CV ATS de la búsqueda y programación de envíos por correo</h2>
          <a id="linkPdfCampana" href="#" target="_blank" style="font-weight:700; color:#2563eb;">Descargar / Ver CV ATS adaptado a esta búsqueda</a>
        </div>

        <label>Asunto del correo (puedes usar {empresa} y {cargo}):</label>
        <input type="text" id="asuntoBase">

        <label>Cuerpo del correo (editable — usa {empresa} al inicio para referenciar a cada empresa):</label>
        <textarea id="cuerpoBase" style="min-height:130px;"></textarea>

        <div class="grid-3" style="margin-top:12px;">
          <div>
            <label style="margin-top:0;">Distribuir envíos en (días):</label>
            <input type="number" id="diasEnvio" value="3" min="1" max="30" oninput="actualizarResumenProgramacion()">
          </div>
          <div>
            <label style="margin-top:0;">Hora de inicio diaria:</label>
            <input type="time" id="horaInicio" value="09:00" oninput="actualizarResumenProgramacion()">
          </div>
          <div>
            <label style="margin-top:0;">Intervalo entre correos:</label>
            <input type="text" value="5 minutos (fijo)" disabled>
          </div>
        </div>
        <div id="resumenProgramacion" class="status" style="color:#1e40af;"></div>

        <div class="actions">
          <button class="success" id="btnProgramar" onclick="programarEnvios()">Programar envíos para vacantes con correo seleccionado</button>
        </div>
        <div id="progStatus" class="status"></div>
      </div>

      <div id="resultados"></div>
    </div>

    <!-- Monitor de Cola Programada -->
    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center;">
        <h2 style="margin:0;">Cola de Envíos Programados (trabajos.db)</h2>
        <div style="display:flex; gap:8px;">
          <button class="secondary" onclick="cargarCola()">Actualizar</button>
          <button class="danger" onclick="cancelarCola()">Cancelar pendientes</button>
        </div>
      </div>
      <table>
        <thead>
          <tr><th>Programado para</th><th>Vacante</th><th>Empresa</th><th>Email</th><th>Estado</th></tr>
        </thead>
        <tbody id="colaBody"></tbody>
      </table>
    </div>
  </div>

  <!-- PESTAÑA 2: ADAPTAR CV Y SCORE ATS -->
  <div id="tab-ats" class="hidden">
    <div class="card">
      <h2>Adaptar CV a una Vacante y Evaluar Match ATS</h2>
      <form id="cvForm">
        <label>1. Sube un CV (opcional si ya guardaste tu CV Maestro en la pestaña 3)</label>
        <input type="file" name="cv_archivo" accept=".pdf,.json,.md,.txt">
        <label>O pégalo en texto (opcional)</label>
        <textarea name="cv_texto" placeholder="Déjalo vacío para usar tu CV Maestro guardado en trabajos.db..."></textarea>
        <label>2. Descripción del cargo / vacante *</label>
        <textarea name="descripcion_cargo" id="ats_desc" required placeholder="Pega aquí la oferta laboral..."></textarea>
        <label>3. Nombre del PDF a descargar (opcional)</label>
        <input type="text" name="nombre_archivo" id="ats_nombre" placeholder="Ej: CV_Adaptado_Empresa">
        <div class="actions" style="margin-top:16px;">
          <button type="button" class="secondary" id="btnAnalizarAts" onclick="analizarATS()">Analizar Match ATS</button>
          <button type="submit" class="primary" style="margin-top:0;" id="atsBtn">Adaptar CV y Descargar PDF</button>
        </div>
        <div id="atsStatus" class="status"></div>
      </form>
      <div id="atsResultado" class="ats-box hidden"></div>
    </div>
  </div>

  <!-- PESTAÑA 3: HISTORIAL Y CV MAESTRO -->
  <div id="tab-historial" class="hidden">
    <div class="card">
      <h2>Tu CV Maestro (Guardado en trabajos.db)</h2>
      <form id="masterCvForm">
        <label>Subir archivo para reemplazar CV Maestro (PDF, JSON, MD o TXT)</label>
        <input type="file" name="cv_archivo" accept=".pdf,.json,.md,.txt">
        <label>O editar/pegar directamente el texto de tu CV Maestro:</label>
        <textarea id="master_cv_text" name="cv_texto" style="min-height:160px;"></textarea>
        <button type="submit" class="primary">Guardar CV Maestro</button>
        <div id="masterStatus" class="status"></div>
      </form>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center;">
        <h2 style="margin:0;">Historial de Postulaciones (<span id="hoyCount">0</span> correos enviados hoy)</h2>
        <button class="secondary" onclick="cargarHistorial()">Actualizar</button>
      </div>
      <table>
        <thead>
          <tr><th>Fecha</th><th>Cargo</th><th>Empresa</th><th>Canal</th><th>Estado</th></tr>
        </thead>
        <tbody id="historialBody"></tbody>
      </table>
    </div>
  </div>

<script>
  let vacantesActuales = [];
  let pdfCampanaActual = "";

  (function poblarCombosAntiguedad() {
    const selDias = document.getElementById("antDias");
    const selHoras = document.getElementById("antHoras");
    const selMin = document.getElementById("antMinutos");
    for (let d = 1; d <= 30; d++) selDias.add(new Option(String(d), String(d)));
    for (let h = 1; h <= 23; h++) selHoras.add(new Option(String(h), String(h)));
    for (let m = 1; m <= 59; m++) selMin.add(new Option(String(m), String(m)));
  })();

  function switchTab(tab, btn) {
    ["vacantes", "ats", "historial"].forEach(t => document.getElementById("tab-" + t).classList.toggle("hidden", t !== tab));
    document.querySelectorAll(".tab-btn").forEach(b => b.classList.remove("active"));
    btn.classList.add("active");
  }

  async function cargarCvMaestro() {
    const res = await fetch("/cv-maestro");
    const data = await res.json();
    document.getElementById("master_cv_text").value = data.cv_maestro || "";
  }
  cargarCvMaestro();

  document.getElementById("masterCvForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const st = document.getElementById("masterStatus");
    st.textContent = "Guardando...";
    try {
      const res = await fetch("/cv-maestro", { method: "POST", body: new FormData(e.target) });
      const data = await res.json();
      if (!res.ok) throw new Error(data.detail);
      document.getElementById("master_cv_text").value = data.cv_maestro;
      st.style.color = "#059669";
      st.textContent = `CV Maestro guardado en trabajos.db (${data.longitud} caracteres).`;
    } catch (err) {
      st.style.color = "#dc2626";
      st.textContent = "Error: " + err.message;
    }
  });

  // Paso 1 + 2: Validar CV Maestro, buscar vacantes con JobSpy y adaptar CV
  async function buscarYPreparar() {
    const btn = document.getElementById("btnBuscar");
    const status = document.getElementById("busquedaStatus");
    const cont = document.getElementById("resultados");
    const panel = document.getElementById("panelCampana");

    try {
      const resCv = await fetch("/cv-maestro");
      const dataCv = await resCv.json();
      if (!dataCv.cv_maestro || !dataCv.cv_maestro.trim()) {
        alert("No existe un CV Maestro cargado. Te llevaremos a la opción 3 para que lo subas o pegues primero.");
        const btnTabHistorial = document.querySelectorAll(".tab-btn")[2];
        switchTab("historial", btnTabHistorial);
        cargarHistorial();
        const masterSt = document.getElementById("masterStatus");
        masterSt.style.color = "#d97706";
        masterSt.textContent = "Carga o pega aquí tu CV Maestro y haz clic en 'Guardar CV Maestro' para poder buscar vacantes.";
        document.getElementById("master_cv_text").focus();
        return;
      }
    } catch (err) {
      status.style.color = "#dc2626";
      status.textContent = "Error al verificar el CV Maestro: " + err.message;
      return;
    }

    const portales = Array.from(document.querySelectorAll(".chk-portal:checked")).map(c => c.value);
    if (portales.length === 0) {
      status.style.color = "#dc2626";
      status.textContent = "Selecciona al menos un portal de empleo.";
      return;
    }

    btn.disabled = true;
    panel.classList.add("hidden");
    cont.innerHTML = "";
    status.style.color = "#374151";
    status.textContent = "1/2 Buscando vacantes en portales (puede tardar 15-30 segundos)...";

    const vDias = document.getElementById("antDias").value;
    const vHoras = document.getElementById("antHoras").value;
    const vMin = document.getElementById("antMinutos").value;

    let horasAntiguedad = null;
    if (vDias !== "" || vHoras !== "" || vMin !== "") {
      const totalHoras =
        (vDias ? parseInt(vDias, 10) * 24 : 0) +
        (vHoras ? parseInt(vHoras, 10) : 0) +
        (vMin ? parseInt(vMin, 10) / 60 : 0);
      if (totalHoras > 0) horasAntiguedad = totalHoras;
    }

    const payload = {
      busqueda: document.getElementById("busqueda").value,
      ubicacion: document.getElementById("ubicacion").value,
      portales: portales,
      solo_remoto: document.getElementById("soloRemoto").checked,
      cantidad: parseInt(document.getElementById("cantidad").value || "15"),
      horas_antiguedad: horasAntiguedad
    };

    try {
      const resVac = await fetch("/buscar-vacantes", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload)
      });
      const dataVac = await resVac.json();
      if (!resVac.ok) throw new Error(dataVac.detail || "Error al buscar vacantes");

      vacantesActuales = dataVac.vacantes;

      if (!vacantesActuales || vacantesActuales.length === 0) {
        status.style.color = "#d97706";
        status.textContent = "No se encontraron vacantes con esos criterios. Prueba con otro término, ubicación o quitando 'Solo Remoto'.";
        panel.classList.add("hidden");
        return;
      }

      status.textContent = `2/2 Se encontraron ${vacantesActuales.length} vacantes. Adaptando CV Maestro a ATS y redactando correo...`;

      let resPrep = await fetch("/preparar-campana", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ busqueda: payload.busqueda, ubicacion: payload.ubicacion, usar_alternativo: false })
      });
      let dataPrep = await resPrep.json();

      if (!resPrep.ok) {
        status.style.color = "#dc2626";
        status.innerHTML = `Error: ${dataPrep.detail || "Fallo en el modelo principal"}<br><span style="color:#d97706;">Intentando conexion con el modelo alternativo...</span>`;

        resPrep = await fetch("/preparar-campana", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ busqueda: payload.busqueda, ubicacion: payload.ubicacion, usar_alternativo: true })
        });
        dataPrep = await resPrep.json();
        if (!resPrep.ok) throw new Error(dataPrep.detail || "Error también con el modelo alternativo");

        // Se logró conexión con el segundo modelo: borrar los mensajes de error
        status.innerHTML = "";
      }

      pdfCampanaActual = dataPrep.pdf_path;
      document.getElementById("linkPdfCampana").href = `/descargar-pdf-campana/${dataPrep.pdf_name}`;
      document.getElementById("asuntoBase").value = dataPrep.asunto_correo;
      document.getElementById("cuerpoBase").value = dataPrep.cuerpo_correo;
      panel.classList.remove("hidden");

      const conEmail = vacantesActuales.filter(v => v.email).length;
      status.style.color = "#059669";
      status.textContent = `Listo: ${vacantesActuales.length} vacantes encontradas (${conEmail} con correo en la descripción) y CV adaptado a ATS.`;

      vacantesActuales.forEach((v, idx) => {
        const valido = v.email && !v.duplicado;
        const div = document.createElement("div");
        div.className = "contact-row";
        div.innerHTML = `
          <div class="contact-left">
            <input type="checkbox" class="chk-contacto" data-idx="${idx}" ${valido ? "checked" : "disabled"} onchange="actualizarResumenProgramacion()">
            <div>
              <strong>${v.cargo}</strong> — <strong>${v.empresa}</strong>
              <span class="badge-portal">${v.portal}</span>
              ${v.duplicado ? `<span class="badge-dup">YA POSTULADO</span>` : ""}<br>
              <small>Ubicación: ${v.ubicacion} | Email en oferta: ${v.email || "No visible (postular por enlace)"}</small>
            </div>
          </div>
          <div style="display:flex; gap:8px; align-items:center;">
            <button class="secondary" onclick="enviarATabATS(${idx})">CV ATS para esta oferta</button>
            ${v.url ? `<a href="${v.url}" target="_blank" onclick="registrarPortal(${idx})" style="font-size:0.85rem; font-weight:700; color:#0a66c2;">Ver oferta</a>` : ""}
          </div>
        `;
        cont.appendChild(div);
      });
      actualizarResumenProgramacion();
    } catch (err) {
      status.style.color = "#dc2626";
      status.textContent = "Error: " + err.message;
    } finally {
      btn.disabled = false;
    }
  }

  function enviarATabATS(idx) {
    const v = vacantesActuales[idx];
    document.getElementById("ats_desc").value = `Cargo: ${v.cargo}\nEmpresa: ${v.empresa}\n\n${v.descripcion}`;
    document.getElementById("ats_nombre").value = `CV_${v.empresa.replace(/[^a-zA-Z0-9]/g, "_")}`;
    switchTab("ats", document.querySelectorAll(".tab-btn")[1]);
  }

  function actualizarResumenProgramacion() {
    const total = document.querySelectorAll(".chk-contacto:checked").length;
    const dias = Math.max(1, parseInt(document.getElementById("diasEnvio").value || "1"));
    const hora = document.getElementById("horaInicio").value || "09:00";
    const porDia = total > 0 ? Math.ceil(total / dias) : 0;
    document.getElementById("resumenProgramacion").textContent =
      `Plan de correo: ${total} correos repartidos en ${dias} día(s) → ${porDia} correos por día, con 5 minutos de diferencia cada uno a partir de las ${hora}.`;
  }

  async function programarEnvios() {
    const seleccionados = Array.from(document.querySelectorAll(".chk-contacto:checked"))
      .map(chk => {
        const v = vacantesActuales[parseInt(chk.dataset.idx)];
        return { nombre: "Equipo de Selección", cargo: v.cargo, empresa: v.empresa, email: v.email, url: v.url };
      });
    const st = document.getElementById("progStatus");
    if (seleccionados.length === 0) {
      st.style.color = "#dc2626";
      st.textContent = "No hay vacantes con correo seleccionadas. Usa 'Ver oferta' para postular en el portal.";
      return;
    }

    const res = await fetch("/programar-envios", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        contactos: seleccionados,
        asunto_base: document.getElementById("asuntoBase").value,
        cuerpo_base: document.getElementById("cuerpoBase").value,
        pdf_path: pdfCampanaActual,
        dias: parseInt(document.getElementById("diasEnvio").value || "1"),
        hora_inicio: document.getElementById("horaInicio").value || "09:00",
        intervalo_minutos: 5
      })
    });
    const data = await res.json();
    if (!res.ok) {
      st.style.color = "#dc2626";
      st.textContent = "Error: " + data.detail;
      return;
    }
    st.style.color = "#059669";
    st.textContent = data.mensaje;
    cargarCola();
  }

  async function cargarCola() {
    const res = await fetch("/cola-envios");
    const data = await res.json();
    document.getElementById("liveBar").textContent = `Programador: ${data.ultimo_evento} | Enviados hoy: ${data.enviados_hoy}`;
    const tbody = document.getElementById("colaBody");
    tbody.innerHTML = data.cola.map(q => {
      const cls = q.estado === "Enviado" ? "badge-ok" : (q.estado === "Error" ? "badge-err" : "badge-pend");
      return `
        <tr>
          <td>${q.programado_para}</td>
          <td><strong>${q.cargo}</strong></td>
          <td>${q.empresa}</td>
          <td>${q.email}</td>
          <td><span class="${cls}">${q.estado}</span><br><small>${q.detalle || ""}</small></td>
        </tr>
      `;
    }).join("") || `<tr><td colspan="5" style="color:#6b7280;">No hay envíos en cola.</td></tr>`;
  }

  async function cancelarCola() {
    await fetch("/cola-envios", { method: "DELETE" });
    cargarCola();
  }

  async function registrarPortal(idx) {
    const v = vacantesActuales[idx];
    await fetch("/registrar-portal", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ cargo: v.cargo, empresa: v.empresa, portal: v.portal, url: v.url })
    });
  }

  cargarCola();
  setInterval(cargarCola, 15000);

  // Pestaña 2: Analizar ATS y Descargar PDF
  async function analizarATS() {
    const btn = document.getElementById("btnAnalizarAts");
    const box = document.getElementById("atsResultado");
    const st = document.getElementById("atsStatus");
    btn.disabled = true;
    st.textContent = "Analizando coincidencia ATS con Gemini...";
    box.classList.add("hidden");

    try {
      const res = await fetch("/analizar-ats", { method: "POST", body: new FormData(document.getElementById("cvForm")) });
      const data = await res.json();
      if (!res.ok) throw new Error(data.detail);
      st.textContent = "";
      box.classList.remove("hidden");
      const color = data.porcentaje_match >= 75 ? "#059669" : (data.porcentaje_match >= 50 ? "#d97706" : "#dc2626");
      box.innerHTML = `
        <div class="score-num" style="color:${color}">${data.porcentaje_match}% Match ATS</div>
        <p style="margin:6px 0 10px;">${data.recomendacion_breve}</p>
        <div><strong>Palabras clave presentes:</strong><br>
          ${data.palabras_clave_presentes.map(k => `<span class="kw-pill kw-ok">${k}</span>`).join("") || "Ninguna"}
        </div>
        <div style="margin-top:10px;"><strong>Palabras clave faltantes:</strong><br>
          ${data.palabras_clave_faltantes.map(k => `<span class="kw-pill kw-miss">${k}</span>`).join("") || "Ninguna"}
        </div>
      `;
    } catch (err) {
      st.style.color = "#dc2626";
      st.textContent = "Error: " + err.message;
    } finally {
      btn.disabled = false;
    }
  }

  document.getElementById("cvForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const btn = document.getElementById("atsBtn");
    const st = document.getElementById("atsStatus");
    btn.disabled = true;
    btn.textContent = "Generando PDF ATS...";
    st.textContent = "";
    try {
      const fd = new FormData(e.target);
      const res = await fetch("/adaptar-cv", { method: "POST", body: fd });
      if (!res.ok) throw new Error((await res.json()).detail || "Error");
      const blob = await res.blob();
      const url = window.URL.createObjectURL(blob);
      const a = document.createElement("a");
      const nombre = (fd.get("nombre_archivo") || "CV_Adaptado_ATS").replace(/\\.pdf$/i, "");
      a.href = url; a.download = `${nombre}.pdf`;
      document.body.appendChild(a); a.click(); a.remove();
      window.URL.revokeObjectURL(url);
      st.style.color = "#059669";
      st.textContent = "PDF descargado correctamente.";
    } catch (err) {
      st.style.color = "#dc2626";
      st.textContent = "Error: " + err.message;
    } finally {
      btn.disabled = false;
      btn.textContent = "Adaptar CV y Descargar PDF";
    }
  });

  // Pestaña 3: Historial
  async function cargarHistorial() {
    const res = await fetch("/historial");
    const data = await res.json();
    document.getElementById("hoyCount").textContent = data.enviados_hoy;
    const tbody = document.getElementById("historialBody");
    tbody.innerHTML = data.historial.map(h => `
      <tr>
        <td>${h.fecha}</td>
        <td><strong>${h.cargo}</strong></td>
        <td>${h.empresa}</td>
        <td>${h.canal}</td>
        <td>
          <select onchange="cambiarEstado(${h.id}, this.value)">
            ${["Enviado", "Postulado", "Respondió", "Entrevista", "Descartado"].map(est =>
              `<option value="${est}" ${h.estado === est ? "selected" : ""}>${est}</option>`
            ).join("")}
          </select>
        </td>
      </tr>
    `).join("");
  }

  async function cambiarEstado(id, estado) {
    await fetch(`/historial/${id}`, {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ estado })
    });
  }
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def home():
    return UI_HTML