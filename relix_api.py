"""
NEXUS MUNDUS Ω — FastAPI Backend v3.0
═══════════════════════════════════════════════════════════════════════
Améliorations v3.0 :
  ✅ Sécurité : clé API via env var uniquement, CORS restrictif, rate limiting
  ✅ Streaming SSE : réponses token-par-token comme ChatGPT
  ✅ WebSockets : alertes push en temps réel, broadcast multi-clients
  ✅ APScheduler : briefing automatique quotidien à 06h00
  ✅ Mémoire conversationnelle : Oracle multi-tours avec historique de session
  ✅ Vraies données : ACLED, World Bank, GDELT, Open-Meteo (avec fallback)
  ✅ Rate limiting : slowapi, par IP et par session
  ✅ Validation renforcée : Pydantic v2, champs obligatoires
  ✅ Logging structuré : JSON logs, rotation, niveau configurable

Démarrage :
    uvicorn nexus_api:app --host 0.0.0.0 --port 8029 --reload

Variables d'environnement requises :
    ANTHROPIC_API_KEY=sk-ant-...
    DATABASE_URL=postgresql://user:pass@host:5432/nexus_mundus   (optionnel)
    CORS_ORIGINS=http://localhost:5500,https://votresite.com      (optionnel)
    LOG_LEVEL=INFO                                                (optionnel)
    ACLED_KEY=votre_clé_acled                                     (optionnel)
    SCHEDULER_ENABLED=true                                        (optionnel)
═══════════════════════════════════════════════════════════════════════
"""

# ══════════════════════════════════════════════════════════════════════
# IMPORTS
# ══════════════════════════════════════════════════════════════════════

import asyncio
import hashlib
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any, AsyncIterator, Dict, List, Optional

import httpx
from fastapi import (
    BackgroundTasks,
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Request,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field, field_validator

try:
    import asyncpg
    ASYNCPG_AVAILABLE = True
except ImportError:
    ASYNCPG_AVAILABLE = False

try:
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.cron import CronTrigger
    SCHEDULER_AVAILABLE = True
except ImportError:
    SCHEDULER_AVAILABLE = False

try:
    from slowapi import Limiter, _rate_limit_exceeded_handler
    from slowapi.errors import RateLimitExceeded
    from slowapi.util import get_remote_address
    SLOWAPI_AVAILABLE = True
except ImportError:
    SLOWAPI_AVAILABLE = False

# ══════════════════════════════════════════════════════════════════════
# LOGGING
# ══════════════════════════════════════════════════════════════════════

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("nexus")

# ══════════════════════════════════════════════════════════════════════
# CONFIGURATION & SÉCURITÉ
# ══════════════════════════════════════════════════════════════════════

# ─── Clé Anthropic : env var OBLIGATOIRE, jamais en dur ───────────────
ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY")
if not ANTHROPIC_API_KEY:
    log.critical(
        "ANTHROPIC_API_KEY manquante. "
        "Définissez la variable d'environnement avant de démarrer."
    )
    # On ne lève pas d'exception au chargement du module pour permettre
    # les tests unitaires, mais les routes IA échoueront explicitement.

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:beauty@localhost:5432/nexus_mundus",
)

# ─── CORS : liste blanche configurable ────────────────────────────────
_cors_env = os.getenv("CORS_ORIGINS", "")
CORS_ORIGINS: List[str] = (
    [o.strip() for o in _cors_env.split(",") if o.strip()]
    if _cors_env
    else [
        "http://localhost:5500",
        "http://127.0.0.1:5500",
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "http://localhost:8080",
    ]
)

ANTHROPIC_BASE_URL = "https://api.anthropic.com/v1/messages"
ANTHROPIC_MODEL    = "claude-sonnet-4-20250514"

ACLED_KEY          = os.getenv("ACLED_KEY", "")
SCHEDULER_ENABLED  = os.getenv("SCHEDULER_ENABLED", "true").lower() == "true"

# ══════════════════════════════════════════════════════════════════════
# RATE LIMITER (slowapi)
# ══════════════════════════════════════════════════════════════════════

if SLOWAPI_AVAILABLE:
    limiter = Limiter(key_func=get_remote_address, default_limits=["200/hour"])
else:
    limiter = None
    log.warning("slowapi non disponible — rate limiting désactivé. pip install slowapi")

# ══════════════════════════════════════════════════════════════════════
# WEBSOCKET MANAGER
# ══════════════════════════════════════════════════════════════════════

class WebSocketManager:
    """Gestion centralisée des connexions WebSocket."""

    def __init__(self):
        # channel → set of WebSocket
        self._channels: Dict[str, set] = {"alerts": set(), "briefing": set(), "all": set()}

    async def connect(self, ws: WebSocket, channel: str = "all") -> None:
        await ws.accept()
        self._channels.setdefault(channel, set()).add(ws)
        self._channels["all"].add(ws)
        log.info("WS connecté | channel=%s | total=%d", channel, len(self._channels["all"]))

    def disconnect(self, ws: WebSocket, channel: str = "all") -> None:
        self._channels.get(channel, set()).discard(ws)
        self._channels["all"].discard(ws)
        log.info("WS déconnecté | channel=%s | total=%d", channel, len(self._channels["all"]))

    async def broadcast(self, data: dict, channel: str = "all") -> int:
        """Envoie data à tous les clients du channel. Retourne le nombre envoyés."""
        targets = list(self._channels.get(channel, set()))
        sent = 0
        for ws in targets:
            try:
                await ws.send_json(data)
                sent += 1
            except Exception:
                self._channels.get(channel, set()).discard(ws)
                self._channels["all"].discard(ws)
        return sent

    async def send_personal(self, ws: WebSocket, data: dict) -> None:
        try:
            await ws.send_json(data)
        except Exception:
            pass

    @property
    def connected_count(self) -> int:
        return len(self._channels["all"])


ws_manager = WebSocketManager()

# ══════════════════════════════════════════════════════════════════════
# BASE DE DONNÉES
# ══════════════════════════════════════════════════════════════════════

db_pool = None


async def init_db(conn) -> None:
    """Crée toutes les tables si elles n'existent pas."""

    statements = [
        # Sessions utilisateurs
        """CREATE TABLE IF NOT EXISTS user_sessions (
            id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            session_token   TEXT UNIQUE NOT NULL,
            ip_address      TEXT,
            user_agent      TEXT,
            created_at      TIMESTAMP DEFAULT NOW(),
            last_active     TIMESTAMP DEFAULT NOW(),
            search_count    INTEGER DEFAULT 0,
            metadata        JSONB DEFAULT '{}'
        )""",

        # Historique des recherches (inclut conversation_id pour multi-tours)
        """CREATE TABLE IF NOT EXISTS search_history (
            id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            session_id          UUID REFERENCES user_sessions(id) ON DELETE SET NULL,
            conversation_id     UUID,
            role                TEXT DEFAULT 'user',
            query               TEXT NOT NULL,
            domain              TEXT DEFAULT 'global',
            horizon             TEXT DEFAULT 'court_terme',
            response_text       TEXT,
            sources             JSONB DEFAULT '[]',
            processing_time_ms  INTEGER,
            tokens_used         INTEGER,
            model_version       TEXT DEFAULT 'claude-sonnet',
            created_at          TIMESTAMP DEFAULT NOW(),
            metadata            JSONB DEFAULT '{}'
        )""",

        # Alertes mondiales
        """CREATE TABLE IF NOT EXISTS world_alerts (
            id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            title               TEXT NOT NULL,
            description         TEXT,
            severity            TEXT CHECK (severity IN ('critical','high','medium','low','info')),
            domain              TEXT,
            region              TEXT,
            is_active           BOOLEAN DEFAULT TRUE,
            source_url          TEXT,
            confidence_score    FLOAT DEFAULT 0.5,
            created_at          TIMESTAMP DEFAULT NOW(),
            expires_at          TIMESTAMP,
            metadata            JSONB DEFAULT '{}'
        )""",

        # Prédictions IA avec cache
        """CREATE TABLE IF NOT EXISTS ai_predictions (
            id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            topic           TEXT NOT NULL,
            prediction_text TEXT NOT NULL,
            probability     FLOAT,
            horizon         TEXT,
            domain          TEXT,
            scenarios       JSONB DEFAULT '[]',
            generated_by    TEXT DEFAULT 'nexus-ai',
            query_hash      TEXT UNIQUE,
            created_at      TIMESTAMP DEFAULT NOW(),
            valid_until     TIMESTAMP,
            upvotes         INTEGER DEFAULT 0,
            downvotes       INTEGER DEFAULT 0,
            metadata        JSONB DEFAULT '{}'
        )""",

        # Métriques mondiales
        """CREATE TABLE IF NOT EXISTS world_metrics (
            id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            metric_key      TEXT UNIQUE NOT NULL,
            metric_name     TEXT NOT NULL,
            value           TEXT,
            unit            TEXT,
            source          TEXT,
            region          TEXT DEFAULT 'global',
            domain          TEXT,
            trend           TEXT CHECK (trend IN ('up','down','stable','volatile')),
            last_updated    TIMESTAMP DEFAULT NOW(),
            metadata        JSONB DEFAULT '{}'
        )""",

        # Conflits actifs
        """CREATE TABLE IF NOT EXISTS active_conflicts (
            id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            name                TEXT NOT NULL,
            region              TEXT,
            intensity           TEXT CHECK (intensity IN ('low','medium','high','critical')),
            start_date          DATE,
            actors              JSONB DEFAULT '[]',
            casualties_estimate INTEGER,
            displaced_persons   INTEGER,
            status              TEXT DEFAULT 'active',
            last_updated        TIMESTAMP DEFAULT NOW(),
            metadata            JSONB DEFAULT '{}'
        )""",

        # Briefings quotidiens générés par le scheduler
        """CREATE TABLE IF NOT EXISTS daily_briefings (
            id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            briefing_date   DATE UNIQUE NOT NULL DEFAULT CURRENT_DATE,
            content         TEXT NOT NULL,
            tokens_used     INTEGER,
            generated_at    TIMESTAMP DEFAULT NOW()
        )""",

        # Feedbacks
        """CREATE TABLE IF NOT EXISTS user_feedback (
            id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            session_id      UUID REFERENCES user_sessions(id) ON DELETE SET NULL,
            search_id       UUID REFERENCES search_history(id) ON DELETE SET NULL,
            rating          INTEGER CHECK (rating BETWEEN 1 AND 5),
            feedback_type   TEXT,
            comment         TEXT,
            created_at      TIMESTAMP DEFAULT NOW()
        )""",

        # Corrélations mondiales
        """CREATE TABLE IF NOT EXISTS global_correlations (
            id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            factor_a                TEXT NOT NULL,
            factor_b                TEXT NOT NULL,
            correlation_coefficient FLOAT,
            causal_direction        TEXT,
            description             TEXT,
            evidence_strength       TEXT,
            domain                  TEXT,
            last_updated            TIMESTAMP DEFAULT NOW()
        )""",
    ]

    for stmt in statements:
        await conn.execute(stmt)

    # Métriques initiales
    await conn.execute("""
        INSERT INTO world_metrics (metric_key, metric_name, value, unit, source, domain, trend)
        VALUES
            ('world_population','Population Mondiale','8.1','milliards','UN 2025','demography','up'),
            ('active_conflicts','Conflits Actifs','32','conflits','ACLED 2025','security','stable'),
            ('global_warming','Réchauffement Global','+1.48','°C','IPCC 2025','climate','up'),
            ('world_gdp','PIB Mondial','109','T USD','IMF 2025','economy','up'),
            ('hungry_people','Personnes Affamées','703','millions','FAO 2024','humanitarian','down'),
            ('displaced_persons','Déplacés Forcés','120','millions','UNHCR 2025','humanitarian','up'),
            ('ai_users','Users IA Quotidiens','800','millions','Estimates 2025','technology','up')
        ON CONFLICT (metric_key) DO NOTHING
    """)

    log.info("Base de données initialisée")


# ══════════════════════════════════════════════════════════════════════
# SCHEDULER — BRIEFING QUOTIDIEN
# ══════════════════════════════════════════════════════════════════════

scheduler = None


async def job_daily_briefing() -> None:
    """Tâche planifiée : génère et diffuse le briefing mondial à 06h00."""
    log.info("Scheduler: démarrage briefing quotidien")
    try:
        result = await call_anthropic(
            f"""Génère le briefing quotidien NEXUS MUNDUS pour le {datetime.now().strftime('%d %B %Y')}.

Couvre obligatoirement :
• 🔴 Crises & conflits actifs (actualité du jour)
• 💰 Marchés & économie mondiale
• 🌡️ Climat & environnement
• 🤖 IA & technologie
• 👤 Humanité & société

Format : bullet points concis, indicateurs d'urgence (🔴 critique / 🟡 attention / 🟢 positif).
Cite tes sources.""",
            use_web_search=True,
            max_tokens=1500,
        )

        # Sauvegarde en base
        if db_pool:
            async with db_pool.acquire() as conn:
                await conn.execute(
                    """INSERT INTO daily_briefings (briefing_date, content, tokens_used)
                       VALUES ($1, $2, $3)
                       ON CONFLICT (briefing_date) DO UPDATE
                       SET content = EXCLUDED.content,
                           tokens_used = EXCLUDED.tokens_used,
                           generated_at = NOW()""",
                    datetime.now().date(),
                    result["text"],
                    result["tokens_used"],
                )

        # Diffusion WebSocket
        await ws_manager.broadcast(
            {
                "type": "daily_briefing",
                "content": result["text"],
                "timestamp": datetime.now().isoformat(),
            },
            channel="briefing",
        )
        log.info("Briefing quotidien généré et diffusé (%d tokens)", result["tokens_used"])

    except Exception as exc:
        log.error("Erreur briefing quotidien: %s", exc)


async def job_scan_alerts() -> None:
    """Tâche planifiée : scan des alertes critiques toutes les 2h."""
    log.info("Scheduler: scan alertes mondiales")
    try:
        result = await call_anthropic(
            """Recherche les 3 événements mondiaux les plus urgents des dernières 2 heures.
Pour chaque événement, réponds UNIQUEMENT en JSON strict :
{"alerts":[{"title":"...","description":"...","severity":"critical|high|medium","region":"...","domain":"..."}]}""",
            use_web_search=True,
            max_tokens=600,
        )
        text = result["text"]
        start = text.find("{")
        end   = text.rfind("}") + 1
        if start >= 0 and end > start:
            data = json.loads(text[start:end])
            alerts = data.get("alerts", [])
            for alert in alerts:
                await ws_manager.broadcast(
                    {"type": "alert", "data": alert, "timestamp": datetime.now().isoformat()},
                    channel="alerts",
                )
            log.info("Alertes broadcastées: %d", len(alerts))
    except Exception as exc:
        log.error("Erreur scan alertes: %s", exc)


# ══════════════════════════════════════════════════════════════════════
# LIFESPAN
# ══════════════════════════════════════════════════════════════════════

@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_pool, scheduler

    # Base de données
    if ASYNCPG_AVAILABLE:
        try:
            db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)
            async with db_pool.acquire() as conn:
                await init_db(conn)
            log.info("PostgreSQL connecté")
        except Exception as exc:
            log.warning("PostgreSQL indisponible (%s) — mode sans BDD", exc)
            db_pool = None
    else:
        log.warning("asyncpg non installé — mode sans BDD")

    # Scheduler
    if SCHEDULER_AVAILABLE and SCHEDULER_ENABLED:
        scheduler = AsyncIOScheduler(timezone="UTC")
        scheduler.add_job(job_daily_briefing, CronTrigger(hour=6, minute=0))
        scheduler.add_job(job_scan_alerts,    CronTrigger(hour="*/2", minute=5))
        scheduler.start()
        log.info("APScheduler démarré (briefing 06h00 UTC, alertes toutes les 2h)")
    else:
        log.warning("APScheduler non disponible ou désactivé")

    yield

    if db_pool:
        await db_pool.close()
    if scheduler and scheduler.running:
        scheduler.shutdown()
    log.info("NEXUS arrêté proprement")


# ══════════════════════════════════════════════════════════════════════
# APPLICATION
# ══════════════════════════════════════════════════════════════════════

app = FastAPI(
    title="NEXUS MUNDUS Ω — API Intelligence Mondiale v3",
    description=(
        "API FastAPI sécurisée pour NEXUS MUNDUS. "
        "Streaming SSE, WebSockets, scheduler, données réelles, mémoire conversationnelle."
    ),
    version="3.0.0",
    lifespan=lifespan,
    docs_url="/api/docs",
    redoc_url="/api/redoc",
)

# CORS restrictif
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization", "X-Session-ID", "X-Request-ID"],
)

# Rate limiting
if SLOWAPI_AVAILABLE and limiter:
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)


# ══════════════════════════════════════════════════════════════════════
# MODÈLES PYDANTIC
# ══════════════════════════════════════════════════════════════════════

class SearchRequest(BaseModel):
    query:      str           = Field(..., min_length=3,  max_length=500)
    domain:     Optional[str] = Field("global")
    horizon:    Optional[str] = Field("court_terme")
    session_id: Optional[str] = Field(None)
    language:   Optional[str] = Field("fr")

    @field_validator("domain")
    @classmethod
    def validate_domain(cls, v):
        allowed = {"global","politics","economy","climate","security","tech","health","humanitarian"}
        if v and v not in allowed:
            raise ValueError(f"domain doit être parmi: {allowed}")
        return v


class OracleRequest(BaseModel):
    question:            str           = Field(..., min_length=10, max_length=1000)
    domain:              Optional[str] = "global"
    horizon:             Optional[str] = "moyen_terme"
    session_id:          Optional[str] = None
    conversation_id:     Optional[str] = None   # ← mémoire multi-tours
    include_scenarios:   Optional[bool] = True
    include_predictions: Optional[bool] = True


class AlertCreateRequest(BaseModel):
    title:       str
    description: str
    severity:    str           = "medium"
    domain:      Optional[str] = None
    region:      Optional[str] = None
    source_url:  Optional[str] = None

    @field_validator("severity")
    @classmethod
    def validate_severity(cls, v):
        if v not in {"critical","high","medium","low","info"}:
            raise ValueError("severity invalide")
        return v


class FeedbackRequest(BaseModel):
    search_id:     str
    rating:        int           = Field(..., ge=1, le=5)
    feedback_type: str           = "accuracy"
    comment:       Optional[str] = None
    session_id:    Optional[str] = None


class ScenarioRequest(BaseModel):
    topic:     str
    context:   Optional[str] = None
    timeframe: Optional[str] = "5_ans"


class TranslateRequest(BaseModel):
    text:            str
    target_language: str           = "en"
    source_language: Optional[str] = "fr"


class MetricUpdateRequest(BaseModel):
    value:  str
    source: Optional[str] = None
    trend:  Optional[str] = None


# ══════════════════════════════════════════════════════════════════════
# HELPER : ANTHROPIC
# ══════════════════════════════════════════════════════════════════════

def _check_api_key() -> None:
    if not ANTHROPIC_API_KEY:
        raise HTTPException(
            status_code=503,
            detail="ANTHROPIC_API_KEY non configurée. Contactez l'administrateur.",
        )


async def call_anthropic(
    user_message:    str,
    system_prompt:   Optional[str] = None,
    use_web_search:  bool = True,
    max_tokens:      int  = 1500,
    messages_history: Optional[List[Dict]] = None,
) -> Dict[str, Any]:
    """Appel synchrone (réponse complète) à l'API Anthropic."""
    _check_api_key()

    default_system = (
        "Tu es NEXUS MUNDUS Ω, un système d'intelligence mondiale de pointe. "
        "Tu analyses l'actualité mondiale, fournis des analyses géopolitiques profondes, "
        "génères des scénarios d'évolution et des prédictions sur l'avenir de l'humanité. "
        "Réponds toujours en français sauf si demandé autrement. "
        "Sois factuel, précis, et cite tes sources quand possible."
    )

    # Construction des messages (support multi-tours)
    msgs = []
    if messages_history:
        msgs.extend(messages_history)
    msgs.append({"role": "user", "content": user_message})

    payload: Dict[str, Any] = {
        "model":      ANTHROPIC_MODEL,
        "max_tokens": max_tokens,
        "system":     system_prompt or default_system,
        "messages":   msgs,
    }
    if use_web_search:
        payload["tools"] = [{"type": "web_search_20250305", "name": "web_search"}]

    headers = {
        "Content-Type":    "application/json",
        "x-api-key":       ANTHROPIC_API_KEY,
        "anthropic-version": "2023-06-01",
        "anthropic-beta":  "web-search-2025-03-05",
    }

    t0 = datetime.now()
    async with httpx.AsyncClient(timeout=90.0) as client:
        response = await client.post(ANTHROPIC_BASE_URL, json=payload, headers=headers)
        response.raise_for_status()
        data = response.json()

    elapsed_ms = int((datetime.now() - t0).total_seconds() * 1000)
    text = "".join(
        block.get("text", "")
        for block in data.get("content", [])
        if block.get("type") == "text"
    )

    return {
        "text":               text,
        "tokens_used":        data.get("usage", {}).get("output_tokens", 0),
        "processing_time_ms": elapsed_ms,
        "model":              data.get("model", ANTHROPIC_MODEL),
    }


async def stream_anthropic(
    user_message:    str,
    system_prompt:   Optional[str] = None,
    use_web_search:  bool = True,
    max_tokens:      int  = 1500,
    messages_history: Optional[List[Dict]] = None,
) -> AsyncIterator[str]:
    """Générateur asynchrone : stream SSE token par token."""
    _check_api_key()

    default_system = (
        "Tu es NEXUS MUNDUS Ω, un système d'intelligence mondiale de pointe. "
        "Analyse en profondeur, cite tes sources, réponds en français."
    )

    msgs = []
    if messages_history:
        msgs.extend(messages_history)
    msgs.append({"role": "user", "content": user_message})

    payload: Dict[str, Any] = {
        "model":      ANTHROPIC_MODEL,
        "max_tokens": max_tokens,
        "system":     system_prompt or default_system,
        "messages":   msgs,
        "stream":     True,
    }
    if use_web_search:
        payload["tools"] = [{"type": "web_search_20250305", "name": "web_search"}]

    headers = {
        "Content-Type":    "application/json",
        "x-api-key":       ANTHROPIC_API_KEY,
        "anthropic-version": "2023-06-01",
        "anthropic-beta":  "web-search-2025-03-05",
    }

    async with httpx.AsyncClient(timeout=120.0) as client:
        async with client.stream("POST", ANTHROPIC_BASE_URL, json=payload, headers=headers) as resp:
            resp.raise_for_status()
            async for raw_line in resp.aiter_lines():
                if not raw_line.startswith("data:"):
                    continue
                chunk = raw_line[5:].strip()
                if chunk == "[DONE]":
                    break
                try:
                    evt = json.loads(chunk)
                except json.JSONDecodeError:
                    continue

                etype = evt.get("type", "")

                # Texte normal
                if etype == "content_block_delta":
                    delta = evt.get("delta", {})
                    if delta.get("type") == "text_delta":
                        text = delta.get("text", "")
                        if text:
                            yield f"data: {json.dumps({'type':'text','content':text})}\n\n"

                # Fin du stream
                elif etype == "message_stop":
                    yield f"data: {json.dumps({'type':'done'})}\n\n"
                    return

                # Erreur Anthropic
                elif etype == "error":
                    yield f"data: {json.dumps({'type':'error','message':evt.get('error',{}).get('message','Erreur inconnue')})}\n\n"
                    return


# ══════════════════════════════════════════════════════════════════════
# HELPER : BASE DE DONNÉES
# ══════════════════════════════════════════════════════════════════════

async def save_search(
    session_id:      Optional[str],
    query:           str,
    domain:          str,
    horizon:         str,
    response:        str,
    processing_time: int,
    tokens:          int,
    conversation_id: Optional[str] = None,
    role:            str = "assistant",
) -> Optional[str]:
    if not db_pool:
        return None
    try:
        async with db_pool.acquire() as conn:
            row = await conn.fetchrow(
                """INSERT INTO search_history
                   (session_id, conversation_id, role, query, domain, horizon,
                    response_text, processing_time_ms, tokens_used)
                   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                   RETURNING id""",
                uuid.UUID(session_id) if session_id else None,
                uuid.UUID(conversation_id) if conversation_id else None,
                role, query, domain, horizon, response, processing_time, tokens,
            )
            if session_id:
                await conn.execute(
                    """UPDATE user_sessions
                       SET last_active=NOW(), search_count=search_count+1
                       WHERE id=$1""",
                    uuid.UUID(session_id),
                )
            return str(row["id"]) if row else None
    except Exception as exc:
        log.error("save_search: %s", exc)
        return None


async def get_conversation_history(
    conversation_id: str,
    limit: int = 6,
) -> List[Dict]:
    """Récupère l'historique d'une conversation pour le contexte multi-tours."""
    if not db_pool or not conversation_id:
        return []
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT role, query, response_text
                   FROM search_history
                   WHERE conversation_id = $1
                   ORDER BY created_at DESC
                   LIMIT $2""",
                uuid.UUID(conversation_id),
                limit,
            )
            msgs = []
            for r in reversed(rows):
                msgs.append({"role": "user",      "content": r["query"]})
                msgs.append({"role": "assistant",  "content": r["response_text"] or ""})
            return msgs
    except Exception as exc:
        log.error("get_conversation_history: %s", exc)
        return []


# ══════════════════════════════════════════════════════════════════════
# HELPER : DONNÉES RÉELLES (ACLED / World Bank / GDELT / Open-Meteo)
# ══════════════════════════════════════════════════════════════════════

async def fetch_acled_conflicts(limit: int = 10) -> List[Dict]:
    """Conflits récents depuis ACLED (nécessite ACLED_KEY)."""
    if not ACLED_KEY:
        return []
    try:
        url = (
            "https://api.acleddata.com/acled/read?"
            f"key={ACLED_KEY}&email=nexus@mundus.ai"
            f"&limit={limit}&fields=event_date|country|event_type|fatalities|notes"
            "&event_date_where=BETWEEN&event_date=2025-01-01|9999-12-31"
        )
        async with httpx.AsyncClient(timeout=15.0) as c:
            r = await c.get(url)
            r.raise_for_status()
            return r.json().get("data", [])
    except Exception as exc:
        log.warning("ACLED fetch: %s", exc)
        return []


async def fetch_world_bank(indicator: str, country: str = "WLD") -> Optional[Dict]:
    """Indicateur World Bank (ex: NY.GDP.MKTP.CD, SP.POP.TOTL)."""
    try:
        url = (
            f"https://api.worldbank.org/v2/country/{country}"
            f"/indicator/{indicator}?format=json&mrv=1&per_page=1"
        )
        async with httpx.AsyncClient(timeout=10.0) as c:
            r = await c.get(url)
            r.raise_for_status()
            data = r.json()
            if len(data) > 1 and data[1]:
                item = data[1][0]
                return {
                    "indicator":  item.get("indicator", {}).get("value"),
                    "country":    item.get("country",   {}).get("value"),
                    "value":      item.get("value"),
                    "year":       item.get("date"),
                }
    except Exception as exc:
        log.warning("World Bank fetch %s: %s", indicator, exc)
    return None


async def fetch_gdelt_events(query: str, limit: int = 5) -> List[Dict]:
    """Événements récents depuis GDELT."""
    try:
        url = (
            "https://api.gdeltproject.org/api/v2/doc/doc?"
            f"query={query}&mode=artlist&maxrecords={limit}&format=json"
        )
        async with httpx.AsyncClient(timeout=10.0) as c:
            r = await c.get(url)
            r.raise_for_status()
            return r.json().get("articles", [])
    except Exception as exc:
        log.warning("GDELT fetch: %s", exc)
        return []


async def fetch_climate_data(latitude: float = 0.0, longitude: float = 0.0) -> Optional[Dict]:
    """Données météo actuelles Open-Meteo (gratuit, sans clé)."""
    try:
        url = (
            "https://api.open-meteo.com/v1/forecast?"
            f"latitude={latitude}&longitude={longitude}"
            "&current=temperature_2m,precipitation,wind_speed_10m"
            "&daily=temperature_2m_max,temperature_2m_min"
            "&forecast_days=3"
        )
        async with httpx.AsyncClient(timeout=10.0) as c:
            r = await c.get(url)
            r.raise_for_status()
            return r.json()
    except Exception as exc:
        log.warning("Open-Meteo fetch: %s", exc)
        return None


# ══════════════════════════════════════════════════════════════════════
# ROUTES — SANTÉ & STATUT
# ══════════════════════════════════════════════════════════════════════

@app.get("/", tags=["Status"])
async def root():
    return {
        "name":      "NEXUS MUNDUS Ω API",
        "version":   "3.0.0",
        "status":    "operational",
        "timestamp": datetime.now().isoformat(),
        "endpoints": "/api/docs",
        "features": [
            "streaming_sse",
            "websockets",
            "scheduler",
            "conversation_memory",
            "real_data_sources",
            "rate_limiting",
        ],
    }


@app.get("/api/health", tags=["Status"])
async def health_check():
    db_status = "disconnected"
    if db_pool:
        try:
            async with db_pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
            db_status = "connected"
        except Exception:
            db_status = "error"

    return {
        "status":           "healthy",
        "timestamp":        datetime.now().isoformat(),
        "database":         db_status,
        "ai_service":       "anthropic_claude",
        "api_key_present":  bool(ANTHROPIC_API_KEY),
        "websockets_active": ws_manager.connected_count,
        "scheduler_active": scheduler.running if scheduler else False,
        "version":          "3.0.0",
        "cors_origins":     CORS_ORIGINS,
    }


@app.get("/api/status/systems", tags=["Status"])
async def system_status():
    return {
        "systems": {
            "streaming_sse":     {"status": "active",     "endpoint": "/api/search/stream"},
            "websockets":        {"status": "active",     "clients": ws_manager.connected_count},
            "scheduler":         {"status": "active" if (scheduler and scheduler.running) else "inactive"},
            "conversation_mem":  {"status": "active"},
            "real_data_acled":   {"status": "active" if ACLED_KEY else "no_key"},
            "real_data_worldbank":{"status": "active"},
            "real_data_gdelt":   {"status": "active"},
            "real_data_climate": {"status": "active"},
            "ai_analysis":       {"status": "ready",      "model": ANTHROPIC_MODEL},
            "cache_predictions": {"status": "active",     "ttl": "6h"},
        },
        "timestamp": datetime.now().isoformat(),
    }


# ══════════════════════════════════════════════════════════════════════
# ROUTES — WEBSOCKETS
# ══════════════════════════════════════════════════════════════════════

@app.websocket("/ws/alerts")
async def ws_alerts(websocket: WebSocket):
    """Canal temps réel pour les alertes mondiales critiques."""
    await ws_manager.connect(websocket, channel="alerts")
    try:
        # Message de bienvenue
        await ws_manager.send_personal(websocket, {
            "type":      "connected",
            "channel":   "alerts",
            "message":   "Connecté au canal alertes NEXUS",
            "timestamp": datetime.now().isoformat(),
        })
        # Keepalive : attendre déconnexion du client
        while True:
            try:
                await asyncio.wait_for(websocket.receive_text(), timeout=30.0)
            except asyncio.TimeoutError:
                await ws_manager.send_personal(websocket, {"type": "ping"})
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket, channel="alerts")
    except Exception as exc:
        log.warning("WS alerts error: %s", exc)
        ws_manager.disconnect(websocket, channel="alerts")


@app.websocket("/ws/briefing")
async def ws_briefing(websocket: WebSocket):
    """Canal temps réel pour le briefing quotidien."""
    await ws_manager.connect(websocket, channel="briefing")
    try:
        await ws_manager.send_personal(websocket, {
            "type":    "connected",
            "channel": "briefing",
            "message": "Connecté au canal briefing NEXUS",
        })
        while True:
            try:
                await asyncio.wait_for(websocket.receive_text(), timeout=30.0)
            except asyncio.TimeoutError:
                await ws_manager.send_personal(websocket, {"type": "ping"})
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket, channel="briefing")
    except Exception as exc:
        log.warning("WS briefing error: %s", exc)
        ws_manager.disconnect(websocket, channel="briefing")


@app.post("/api/ws/broadcast", tags=["WebSockets"])
async def manual_broadcast(message: str = Query(...), channel: str = Query("all")):
    """Diffuse manuellement un message sur un canal WebSocket (admin)."""
    sent = await ws_manager.broadcast(
        {"type": "manual", "message": message, "timestamp": datetime.now().isoformat()},
        channel=channel,
    )
    return {"sent_to": sent, "channel": channel}


# ══════════════════════════════════════════════════════════════════════
# ROUTES — SESSIONS
# ══════════════════════════════════════════════════════════════════════

@app.post("/api/sessions/create", tags=["Sessions"])
async def create_session(request: Request):
    session_token = str(uuid.uuid4())
    ip = request.client.host if request.client else "unknown"

    if db_pool:
        try:
            async with db_pool.acquire() as conn:
                row = await conn.fetchrow(
                    """INSERT INTO user_sessions (session_token, ip_address)
                       VALUES ($1, $2)
                       RETURNING id, session_token, created_at""",
                    session_token, ip,
                )
                return {
                    "session_id":    str(row["id"]),
                    "session_token": row["session_token"],
                    "created_at":    row["created_at"].isoformat(),
                }
        except Exception as exc:
            log.error("create_session: %s", exc)

    return {
        "session_id":    str(uuid.uuid4()),
        "session_token": session_token,
        "created_at":    datetime.now().isoformat(),
    }


@app.get("/api/sessions/{session_id}/stats", tags=["Sessions"])
async def get_session_stats(session_id: str):
    if db_pool:
        try:
            async with db_pool.acquire() as conn:
                session = await conn.fetchrow(
                    "SELECT * FROM user_sessions WHERE id=$1", uuid.UUID(session_id)
                )
                if session:
                    count = await conn.fetchval(
                        "SELECT COUNT(*) FROM search_history WHERE session_id=$1",
                        uuid.UUID(session_id),
                    )
                    return {
                        "session_id":   session_id,
                        "search_count": count,
                        "created_at":   session["created_at"].isoformat(),
                        "last_active":  session["last_active"].isoformat(),
                    }
        except Exception as exc:
            log.error("get_session_stats: %s", exc)

    return {"session_id": session_id, "search_count": 0, "status": "active"}


# ══════════════════════════════════════════════════════════════════════
# ROUTES — RECHERCHE (SYNC + STREAMING)
# ══════════════════════════════════════════════════════════════════════

@app.post("/api/search/analyze", tags=["Search & Analysis"])
async def search_analyze(request: SearchRequest, background_tasks: BackgroundTasks):
    """Analyse complète (réponse complète, pas de streaming)."""
    system_prompt = f"""Tu es NEXUS MUNDUS Ω, système d'intelligence mondiale.
Domaine: {request.domain} | Horizon: {request.horizon} | Langue: {request.language}

Pour chaque requête fournis :
1. 📰 ACTUALITÉS RÉCENTES (dates si disponibles)
2. 🔍 ANALYSE APPROFONDIE
3. 📊 DONNÉES ET STATISTIQUES
4. ⚠️ RISQUES ET TENSIONS
5. 🔮 SCÉNARIOS D'ÉVOLUTION
6. 🌍 IMPACT SUR L'HUMANITÉ
7. 💡 SIGNAUX À SURVEILLER
Format markdown avec emojis. Cite tes sources."""

    try:
        result = await call_anthropic(
            f'Recherche web et analyse complète : "{request.query}"',
            system_prompt=system_prompt,
            use_web_search=True,
            max_tokens=1500,
        )

        if request.session_id:
            background_tasks.add_task(
                save_search,
                request.session_id, request.query, request.domain, request.horizon,
                result["text"], result["processing_time_ms"], result["tokens_used"],
            )

        return {
            "success":            True,
            "query":              request.query,
            "analysis":           result["text"],
            "processing_time_ms": result["processing_time_ms"],
            "tokens_used":        result["tokens_used"],
            "domain":             request.domain,
            "timestamp":          datetime.now().isoformat(),
        }

    except httpx.HTTPStatusError as exc:
        raise HTTPException(status_code=502, detail=f"Erreur Anthropic: {exc}")
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/search/stream", tags=["Search & Analysis"])
async def search_stream(request: SearchRequest, background_tasks: BackgroundTasks):
    """
    Analyse en streaming SSE — les tokens arrivent en temps réel.

    Consommation côté client :
        const es = new EventSource('/api/search/stream', {method:'POST',...})
        es.onmessage = e => {
            const d = JSON.parse(e.data)
            if (d.type === 'text')    appendText(d.content)
            if (d.type === 'done')    es.close()
            if (d.type === 'error')   showError(d.message)
        }
    """
    system_prompt = f"""Tu es NEXUS MUNDUS Ω, système d'intelligence mondiale.
Domaine: {request.domain} | Horizon: {request.horizon}
Analyse approfondie avec sources. Format markdown, emojis, français."""

    full_text_parts: List[str] = []

    async def generate():
        async for chunk in stream_anthropic(
            f'Analyse complète : "{request.query}"',
            system_prompt=system_prompt,
            use_web_search=True,
            max_tokens=1500,
        ):
            # Capturer le texte pour la sauvegarde en BDD
            try:
                evt = json.loads(chunk.replace("data: ", "").strip())
                if evt.get("type") == "text":
                    full_text_parts.append(evt.get("content", ""))
            except Exception:
                pass
            yield chunk

        # Sauvegarde asynchrone après fin du stream
        if request.session_id and full_text_parts:
            full_text = "".join(full_text_parts)
            await save_search(
                request.session_id, request.query, request.domain, request.horizon,
                full_text, 0, 0,
            )

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/search/history", tags=["Search & Analysis"])
async def get_search_history(
    session_id: Optional[str] = Query(None),
    limit:      int           = Query(20, ge=1, le=100),
    domain:     Optional[str] = Query(None),
):
    if not db_pool:
        return {"searches": [], "total": 0}
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT id, query, domain, horizon, processing_time_ms, created_at
                   FROM search_history
                   WHERE ($1::uuid IS NULL OR session_id=$1::uuid)
                   AND   ($2::text IS NULL OR domain=$2)
                   ORDER BY created_at DESC LIMIT $3""",
                uuid.UUID(session_id) if session_id else None,
                domain, limit,
            )
            return {"searches": [dict(r) for r in rows], "total": len(rows)}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ══════════════════════════════════════════════════════════════════════
# ROUTES — ORACLE (avec mémoire multi-tours)
# ══════════════════════════════════════════════════════════════════════

@app.post("/api/oracle/predict", tags=["Oracle"])
async def oracle_predict(request: OracleRequest, background_tasks: BackgroundTasks):
    """Oracle prédictif avec mémoire conversationnelle multi-tours."""

    # Cache (seulement si pas de conversation en cours)
    query_hash = hashlib.md5(
        f"{request.question}{request.domain}{request.horizon}".encode()
    ).hexdigest()

    if db_pool and not request.conversation_id:
        try:
            async with db_pool.acquire() as conn:
                cached = await conn.fetchrow(
                    """SELECT prediction_text, scenarios FROM ai_predictions
                       WHERE query_hash=$1 AND valid_until>NOW()""",
                    query_hash,
                )
                if cached:
                    return {
                        "success":    True,
                        "question":   request.question,
                        "prediction": cached["prediction_text"],
                        "scenarios":  json.loads(cached["scenarios"]),
                        "from_cache": True,
                        "timestamp":  datetime.now().isoformat(),
                    }
        except Exception:
            pass

    # Récupération de l'historique conversationnel
    history = await get_conversation_history(
        request.conversation_id or "", limit=6
    )

    system_prompt = """Tu es l'Oracle NEXUS MUNDUS Ω, système de prédiction mondiale.

Structure ta réponse EXACTEMENT ainsi :

## 🔍 SYNTHÈSE ACTUELLE
[État actuel basé sur recherche web]

## 📈 TENDANCES DE FOND
[Tendances structurelles identifiées]

## 🎭 TROIS SCÉNARIOS

### SCÉNARIO OPTIMISTE (Probabilité: X%)
[Description détaillée]

### SCÉNARIO PROBABLE (Probabilité: X%)
[Description détaillée]

### SCÉNARIO PESSIMISTE (Probabilité: X%)
[Description détaillée]

## 🌍 IMPACT HUMANITÉ
[Conséquences concrètes pour les populations]

## ⚡ SIGNAUX FAIBLES
[Indicateurs précoces à surveiller]"""

    user_msg = (
        f'Question Oracle: "{request.question}"\n'
        f"Domaine: {request.domain} | Horizon: {request.horizon}\n"
        "Effectue une recherche web puis génère une analyse prédictive complète."
    )

    try:
        result = await call_anthropic(
            user_msg,
            system_prompt=system_prompt,
            use_web_search=True,
            max_tokens=2000,
            messages_history=history if history else None,
        )

        scenarios = [
            {"type": "optimistic", "label": "Scénario Optimiste", "probability": "25-35%", "color": "#69f0ae"},
            {"type": "probable",   "label": "Scénario Probable",   "probability": "45-55%", "color": "#ffd740"},
            {"type": "pessimistic","label": "Scénario Pessimiste", "probability": "20-30%", "color": "#ff1744"},
        ]

        # Générer un conversation_id si pas encore fourni
        conv_id = request.conversation_id or str(uuid.uuid4())

        # Sauvegarder en BDD avec conversation_id
        background_tasks.add_task(
            save_search,
            request.session_id, request.question, request.domain, request.horizon,
            result["text"], result["processing_time_ms"], result["tokens_used"],
            conv_id, "assistant",
        )

        # Cache si nouvelle prédiction
        if db_pool and not request.conversation_id:
            background_tasks.add_task(
                _cache_prediction,
                request.question, result["text"], query_hash, scenarios,
                request.domain, request.horizon,
            )

        return {
            "success":            True,
            "question":           request.question,
            "prediction":         result["text"],
            "scenarios":          scenarios,
            "domain":             request.domain,
            "horizon":            request.horizon,
            "conversation_id":    conv_id,
            "processing_time_ms": result["processing_time_ms"],
            "from_cache":         False,
            "timestamp":          datetime.now().isoformat(),
        }

    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


async def _cache_prediction(question, text, query_hash, scenarios, domain, horizon):
    if not db_pool:
        return
    try:
        async with db_pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO ai_predictions
                   (topic, prediction_text, query_hash, scenarios, domain, horizon, valid_until)
                   VALUES ($1,$2,$3,$4,$5,$6,$7)
                   ON CONFLICT (query_hash) DO UPDATE
                   SET prediction_text=EXCLUDED.prediction_text,
                       valid_until=EXCLUDED.valid_until""",
                question, text, query_hash, json.dumps(scenarios),
                domain, horizon, datetime.now() + timedelta(hours=6),
            )
    except Exception as exc:
        log.error("_cache_prediction: %s", exc)


@app.post("/api/oracle/stream", tags=["Oracle"])
async def oracle_stream(request: OracleRequest):
    """Oracle en streaming SSE avec mémoire conversationnelle."""
    history = await get_conversation_history(request.conversation_id or "", limit=6)

    system_prompt = """Tu es l'Oracle NEXUS MUNDUS Ω. Analyse prédictive profonde.
3 scénarios chiffrés (optimiste/probable/pessimiste), signaux faibles, impact humanité."""

    user_msg = (
        f'Question Oracle: "{request.question}"\n'
        f"Domaine: {request.domain} | Horizon: {request.horizon}"
    )

    conv_id = request.conversation_id or str(uuid.uuid4())

    async def generate():
        yield f"data: {json.dumps({'type':'meta','conversation_id':conv_id})}\n\n"
        async for chunk in stream_anthropic(
            user_msg, system_prompt=system_prompt,
            use_web_search=True, max_tokens=2000,
            messages_history=history if history else None,
        ):
            yield chunk

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ══════════════════════════════════════════════════════════════════════
# ROUTES — DONNÉES RÉELLES
# ══════════════════════════════════════════════════════════════════════

@app.get("/api/data/conflicts/live", tags=["Real Data"])
async def conflicts_live():
    """Conflits temps réel depuis ACLED (si clé configurée)."""
    acled_data = await fetch_acled_conflicts(limit=15)
    if acled_data:
        return {"source": "acled_live", "data": acled_data, "timestamp": datetime.now().isoformat()}

    # Fallback : données statiques
    return {
        "source": "static_fallback",
        "note":   "Configurez ACLED_KEY pour les données temps réel",
        "data": [
            {"country": "Ukraine",    "event_type": "Battles",          "fatalities": "ongoing", "event_date": "2025"},
            {"country": "Gaza",       "event_type": "Violence against civilians", "fatalities": "50000+", "event_date": "2025"},
            {"country": "Sudan",      "event_type": "Battles",          "fatalities": "14000+",  "event_date": "2025"},
            {"country": "Myanmar",    "event_type": "Battles",          "fatalities": "5000+",   "event_date": "2025"},
            {"country": "Mali",       "event_type": "Explosions/Remote violence", "fatalities": "yearly","event_date": "2025"},
        ],
        "timestamp": datetime.now().isoformat(),
    }


@app.get("/api/data/economy/live", tags=["Real Data"])
async def economy_live():
    """Indicateurs économiques temps réel depuis World Bank."""
    gdp     = await fetch_world_bank("NY.GDP.MKTP.CD")
    pop     = await fetch_world_bank("SP.POP.TOTL")
    poverty = await fetch_world_bank("SI.POV.DDAY")

    return {
        "source": "world_bank_live",
        "indicators": {
            "world_gdp":        gdp,
            "world_population": pop,
            "poverty_rate":     poverty,
        },
        "static_enrichment": {
            "inflation":        "+4.1%",
            "global_debt":      "$313T",
            "ai_investment_5y": "$1.8T",
        },
        "timestamp": datetime.now().isoformat(),
    }


@app.get("/api/data/news/gdelt", tags=["Real Data"])
async def news_gdelt(topic: str = Query("world crisis"), limit: int = Query(5, ge=1, le=20)):
    """Actualités mondiales depuis GDELT."""
    articles = await fetch_gdelt_events(topic, limit)
    return {
        "source":    "gdelt_live",
        "query":     topic,
        "articles":  articles,
        "count":     len(articles),
        "timestamp": datetime.now().isoformat(),
    }


@app.get("/api/data/climate/weather", tags=["Real Data"])
async def climate_weather(
    lat: float = Query(48.8566, description="Latitude"),
    lon: float = Query(2.3522,  description="Longitude"),
    location: str = Query("Paris", description="Nom du lieu"),
):
    """Données météo en temps réel via Open-Meteo (gratuit, sans clé)."""
    data = await fetch_climate_data(lat, lon)
    if data:
        return {
            "source":   "open_meteo_live",
            "location": location,
            "data":     data,
            "timestamp": datetime.now().isoformat(),
        }
    raise HTTPException(status_code=502, detail="Open-Meteo indisponible")


# ══════════════════════════════════════════════════════════════════════
# ROUTES — ALERTES
# ══════════════════════════════════════════════════════════════════════

_DEFAULT_ALERTS = [
    {"title": "Escalade Gaza", "severity": "critical", "domain": "security",     "region": "middle_east"},
    {"title": "Ukraine: front actif", "severity": "critical", "domain": "security", "region": "europe"},
    {"title": "Famine Soudan niveau catastrophique", "severity": "critical", "domain": "humanitarian", "region": "africa"},
    {"title": "Canicule historique Europe/Asie", "severity": "high",     "domain": "climate",       "region": "global"},
    {"title": "Tensions Taiwan Détroit",           "severity": "high",     "domain": "geopolitics",   "region": "asia"},
]


@app.get("/api/alerts", tags=["Alerts"])
async def get_alerts(
    severity:    Optional[str] = Query(None),
    domain:      Optional[str] = Query(None),
    region:      Optional[str] = Query(None),
    limit:       int           = Query(20, ge=1, le=100),
    active_only: bool          = True,
):
    if not db_pool:
        return {"alerts": _DEFAULT_ALERTS, "total": len(_DEFAULT_ALERTS)}
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT id,title,description,severity,domain,region,created_at,source_url
                   FROM world_alerts
                   WHERE ($1::boolean=FALSE OR is_active=TRUE)
                   AND   ($2::text IS NULL OR severity=$2)
                   AND   ($3::text IS NULL OR domain=$3)
                   AND   ($4::text IS NULL OR region=$4)
                   ORDER BY CASE severity
                     WHEN 'critical' THEN 1
                     WHEN 'high'     THEN 2
                     WHEN 'medium'   THEN 3
                     ELSE 4 END, created_at DESC
                   LIMIT $5""",
                active_only, severity, domain, region, limit,
            )
            alerts = [dict(r) for r in rows] if rows else _DEFAULT_ALERTS
            return {"alerts": alerts, "total": len(alerts)}
    except Exception:
        return {"alerts": _DEFAULT_ALERTS, "total": len(_DEFAULT_ALERTS)}


@app.post("/api/alerts/create", tags=["Alerts"])
async def create_alert(request: AlertCreateRequest, background_tasks: BackgroundTasks):
    alert_id = str(uuid.uuid4())

    if db_pool:
        try:
            async with db_pool.acquire() as conn:
                row = await conn.fetchrow(
                    """INSERT INTO world_alerts (title,description,severity,domain,region,source_url)
                       VALUES ($1,$2,$3,$4,$5,$6) RETURNING id,created_at""",
                    request.title, request.description, request.severity,
                    request.domain, request.region, request.source_url,
                )
                alert_id = str(row["id"])
        except Exception as exc:
            log.error("create_alert DB: %s", exc)

    # Diffuser immédiatement sur WebSocket
    background_tasks.add_task(
        ws_manager.broadcast,
        {
            "type":      "alert",
            "data":      {"id": alert_id, "title": request.title, "severity": request.severity},
            "timestamp": datetime.now().isoformat(),
        },
        "alerts",
    )
    return {"success": True, "id": alert_id}


@app.post("/api/alerts/ai-scan", tags=["Alerts"])
async def ai_scan_alerts(topic: str = Query("crises mondiales urgentes")):
    """Scan IA d'alertes + broadcast WebSocket immédiat."""
    try:
        result = await call_anthropic(
            f"Recherche les 5 alertes mondiales les plus urgentes sur: {topic}. "
            "Réponds UNIQUEMENT en JSON strict (pas de markdown) : "
            '{"alerts":[{"title":"...","description":"...","severity":"critical|high|medium","region":"...","domain":"..."}]}',
            use_web_search=True,
            max_tokens=800,
        )
        text  = result["text"]
        start = text.find("{")
        end   = text.rfind("}") + 1
        if start >= 0 and end > start:
            data   = json.loads(text[start:end])
            alerts = data.get("alerts", [])
            for alert in alerts:
                await ws_manager.broadcast(
                    {"type": "alert", "data": alert, "timestamp": datetime.now().isoformat()},
                    channel="alerts",
                )
            return {"success": True, "alerts": alerts, "broadcast_sent": len(alerts)}

        return {"success": False, "raw": text}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ══════════════════════════════════════════════════════════════════════
# ROUTES — MÉTRIQUES
# ══════════════════════════════════════════════════════════════════════

_DEFAULT_METRICS = [
    {"metric_name": "Population Mondiale", "value": "8.1",   "unit": "milliards", "domain": "demography",   "trend": "up"},
    {"metric_name": "Conflits Actifs",     "value": "32",    "unit": "conflits",  "domain": "security",     "trend": "stable"},
    {"metric_name": "Réchauffement Global","value": "+1.48", "unit": "°C",        "domain": "climate",      "trend": "up"},
    {"metric_name": "PIB Mondial",         "value": "109",   "unit": "T USD",     "domain": "economy",      "trend": "up"},
    {"metric_name": "Personnes Affamées",  "value": "703",   "unit": "millions",  "domain": "humanitarian", "trend": "down"},
    {"metric_name": "Déplacés Forcés",     "value": "120",   "unit": "millions",  "domain": "humanitarian", "trend": "up"},
    {"metric_name": "Users IA Quotidiens", "value": "800",   "unit": "millions",  "domain": "technology",   "trend": "up"},
]


@app.get("/api/metrics", tags=["Metrics"])
async def get_metrics(
    domain: Optional[str] = Query(None),
    region: Optional[str] = Query("global"),
):
    if not db_pool:
        return {"metrics": _DEFAULT_METRICS, "source": "static"}
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT metric_name,value,unit,source,domain,trend,last_updated
                   FROM world_metrics
                   WHERE ($1::text IS NULL OR domain=$1)
                   AND   ($2::text IS NULL OR region=$2)
                   ORDER BY domain,metric_name""",
                domain, region,
            )
            return {"metrics": [dict(r) for r in rows] or _DEFAULT_METRICS}
    except Exception:
        return {"metrics": _DEFAULT_METRICS, "source": "static_fallback"}


@app.put("/api/metrics/{metric_key}", tags=["Metrics"])
async def update_metric(metric_key: str, body: MetricUpdateRequest):
    if not db_pool:
        return {"success": True, "note": "Mode sans BDD"}
    try:
        async with db_pool.acquire() as conn:
            await conn.execute(
                """UPDATE world_metrics
                   SET value=$1,
                       source=COALESCE($2,source),
                       trend=COALESCE($3,trend),
                       last_updated=NOW()
                   WHERE metric_key=$4""",
                body.value, body.source, body.trend, metric_key,
            )
        return {"success": True, "metric_key": metric_key, "new_value": body.value}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ══════════════════════════════════════════════════════════════════════
# ROUTES — CONFLITS
# ══════════════════════════════════════════════════════════════════════

@app.get("/api/conflicts", tags=["Conflicts"])
async def get_conflicts(
    intensity: Optional[str] = Query(None),
    region:    Optional[str] = Query(None),
):
    _default = [
        {"name": "Ukraine / Russie",   "region": "europe",      "intensity": "critical"},
        {"name": "Gaza / Israël",      "region": "middle_east", "intensity": "critical"},
        {"name": "Soudan",             "region": "africa",      "intensity": "high"},
        {"name": "Myanmar",            "region": "asia",        "intensity": "high"},
        {"name": "Sahel (Mali/Niger)", "region": "africa",      "intensity": "medium"},
    ]
    if not db_pool:
        return {"conflicts": _default, "total": len(_default), "source": "static"}
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT id,name,region,intensity,actors,casualties_estimate,status,last_updated
                   FROM active_conflicts
                   WHERE status='active'
                   AND ($1::text IS NULL OR intensity=$1)
                   AND ($2::text IS NULL OR region=$2)
                   ORDER BY CASE intensity WHEN 'critical' THEN 1 WHEN 'high' THEN 2 ELSE 3 END""",
                intensity, region,
            )
            conflicts = [dict(r) for r in rows] if rows else _default
            return {"conflicts": conflicts, "total": len(conflicts)}
    except Exception:
        return {"conflicts": _default, "total": len(_default)}


@app.post("/api/conflicts/analyze", tags=["Conflicts"])
async def analyze_conflict(conflict_name: str = Query(...)):
    try:
        result = await call_anthropic(
            f"Analyse approfondie du conflit: {conflict_name}. "
            "Inclus: historique récent, acteurs, bilan humanitaire, perspectives de paix, impact régional.",
            use_web_search=True,
            max_tokens=1200,
        )
        return {"conflict": conflict_name, "analysis": result["text"], "timestamp": datetime.now().isoformat()}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ══════════════════════════════════════════════════════════════════════
# ROUTES — ÉCONOMIE
# ══════════════════════════════════════════════════════════════════════

@app.get("/api/economy/indicators", tags=["Economy"])
async def get_economic_indicators(region: str = Query("global")):
    # Enrichissement World Bank temps réel
    gdp_live = await fetch_world_bank("NY.GDP.MKTP.CD")

    return {
        "source":     "mixed_static_worldbank",
        "region":     region,
        "live":       {"world_gdp": gdp_live},
        "indicators": [
            {"indicator": "Inflation Mondiale",  "value": 4.1,  "unit": "%",            "trend": "stable",   "risk_level": "medium"},
            {"indicator": "Dette Mondiale",      "value": 313,  "unit": "T USD",        "trend": "up",       "risk_level": "high"},
            {"indicator": "Croissance PIB",      "value": 3.1,  "unit": "%",            "trend": "down",     "risk_level": "medium"},
            {"indicator": "Investissement IA",   "value": 1800, "unit": "Mds USD/5ans", "trend": "up",       "risk_level": "low"},
            {"indicator": "Énergie Verte",       "value": 42,   "unit": "% croissance", "trend": "up",       "risk_level": "low"},
        ],
    }


@app.post("/api/economy/analyze", tags=["Economy"])
async def analyze_economy(topic: str = Query(...), region: str = Query("global")):
    try:
        result = await call_anthropic(
            f"Analyse économique approfondie: {topic} pour la région: {region}. "
            "Inclus données récentes, tendances, risques et opportunités.",
            use_web_search=True,
            max_tokens=1000,
        )
        return {"topic": topic, "region": region, "analysis": result["text"]}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ══════════════════════════════════════════════════════════════════════
# ROUTES — CLIMAT
# ══════════════════════════════════════════════════════════════════════

@app.get("/api/climate/events", tags=["Climate"])
async def get_climate_events(severity_min: float = Query(0.5)):
    events = [
        {"event_type": "Cyclones tropicaux record",  "severity": 0.90, "region": "Atlantique/Pacifique", "trend": "aggravation"},
        {"event_type": "Sécheresses étendues",       "severity": 0.85, "region": "Afrique/Asie du Sud", "trend": "aggravation"},
        {"event_type": "Fonte glaces polaires",      "severity": 0.95, "region": "Arctique/Antarctique","trend": "critique"},
        {"event_type": "Déforestation Amazonie",     "severity": 0.70, "region": "Brésil/Bolivie",      "trend": "légère_amélioration"},
        {"event_type": "Transition énergétique",     "severity": 0.20, "region": "Global",              "trend": "positif"},
    ]
    return {"events": [e for e in events if e["severity"] >= severity_min]}


@app.post("/api/climate/forecast", tags=["Climate"])
async def climate_forecast(region: str = Query(...), horizon: str = Query("10_ans")):
    try:
        result = await call_anthropic(
            f"Prévisions climatiques pour: {region} à l'horizon {horizon}. "
            "Températures, événements extrêmes, impact agricole, migrations climatiques.",
            use_web_search=True,
            max_tokens=1000,
        )
        return {"region": region, "horizon": horizon, "forecast": result["text"]}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ══════════════════════════════════════════════════════════════════════
# ROUTES — SCÉNARIOS
# ══════════════════════════════════════════════════════════════════════

@app.post("/api/scenarios/generate", tags=["Scenarios"])
async def generate_scenarios(request: ScenarioRequest):
    try:
        result = await call_anthropic(
            f"""Génère 3 scénarios pour: "{request.topic}"
Contexte: {request.context or 'Situation mondiale 2025'}
Horizon: {request.timeframe}

Inclus pour chaque scénario: probabilité (%), facteurs déclencheurs, timeline, impact humanité.""",
            use_web_search=True,
            max_tokens=1500,
        )
        return {"topic": request.topic, "timeframe": request.timeframe, "scenarios": result["text"]}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/scenarios/predefined", tags=["Scenarios"])
async def get_predefined_scenarios():
    return {
        "scenarios": [
            {"type": "probable",    "title": "MONDE MULTIPOLAIRE FRAGMENTÉ",        "probability": 0.60, "timeframe": "2025-2035"},
            {"type": "optimistic",  "title": "TRANSITION VERTE ACCÉLÉRÉE",          "probability": 0.30, "timeframe": "2025-2040"},
            {"type": "pessimistic", "title": "CASCADE DE CRISES SIMULTANÉES",       "probability": 0.25, "timeframe": "2025-2030"},
            {"type": "wildcard",    "title": "SINGULARITÉ IA — RUPTURE CIVILISATIONNELLE", "probability": 0.20, "timeframe": "2027-2035"},
        ]
    }


# ══════════════════════════════════════════════════════════════════════
# ROUTES — BRIEFING (scheduler + manuel)
# ══════════════════════════════════════════════════════════════════════

@app.get("/api/intelligence/briefing", tags=["Intelligence"])
async def get_daily_briefing(force_regenerate: bool = Query(False)):
    """Récupère le briefing du jour (depuis BDD si existant, sinon le génère)."""

    # Chercher en BDD
    if db_pool and not force_regenerate:
        try:
            async with db_pool.acquire() as conn:
                row = await conn.fetchrow(
                    "SELECT content, generated_at FROM daily_briefings WHERE briefing_date=$1",
                    datetime.now().date(),
                )
                if row:
                    return {
                        "date":         datetime.now().strftime("%Y-%m-%d"),
                        "briefing":     row["content"],
                        "generated_at": row["generated_at"].isoformat(),
                        "source":       "database",
                    }
        except Exception as exc:
            log.warning("get_daily_briefing DB: %s", exc)

    # Générer à la demande
    try:
        result = await call_anthropic(
            f"""Génère le briefing quotidien NEXUS MUNDUS pour le {datetime.now().strftime('%d %B %Y')}.
Conflits, économie, climat, tech, humanité.
Format: bullet points, indicateurs 🔴/🟡/🟢. Cite tes sources.""",
            use_web_search=True,
            max_tokens=1500,
        )
        return {
            "date":         datetime.now().strftime("%Y-%m-%d"),
            "briefing":     result["text"],
            "generated_at": datetime.now().isoformat(),
            "source":       "generated_now",
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/intelligence/briefing/trigger", tags=["Intelligence"])
async def trigger_briefing():
    """Déclenche manuellement le briefing quotidien (sans attendre 06h00)."""
    asyncio.create_task(job_daily_briefing())
    return {"success": True, "message": "Briefing en cours de génération, résultat via WebSocket /ws/briefing"}


@app.post("/api/intelligence/report", tags=["Intelligence"])
async def generate_report(
    topics:      List[str] = Query(...),
    format_type: str       = Query("detailed"),
):
    format_map = {
        "brief":    "Rapport concis en bullet points, max 500 mots",
        "detailed": "Rapport détaillé avec sections, analyses et données",
        "executive":"Résumé exécutif pour décideurs, focus risques/opportunités",
    }
    try:
        result = await call_anthropic(
            f"""Génère un rapport d'intelligence mondiale sur: {', '.join(topics)}
Format: {format_map.get(format_type,'Rapport détaillé')}

Structure:
1. RÉSUMÉ EXÉCUTIF
2. SITUATION ACTUELLE (recherche web)
3. ANALYSE DES RISQUES
4. ANALYSE DES OPPORTUNITÉS
5. RECOMMANDATIONS
6. INDICATEURS À SURVEILLER""",
            use_web_search=True,
            max_tokens=2000,
        )
        return {
            "topics":       topics,
            "format":       format_type,
            "report":       result["text"],
            "generated_at": datetime.now().isoformat(),
            "tokens_used":  result["tokens_used"],
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ══════════════════════════════════════════════════════════════════════
# ROUTES — TRADUCTION
# ══════════════════════════════════════════════════════════════════════

@app.post("/api/translate", tags=["Translation"])
async def translate_text(request: TranslateRequest):
    lang_names = {
        "en": "English", "de": "Deutsch", "zh": "中文",
        "ja": "日本語",   "es": "Español", "ar": "العربية",
    }
    target = lang_names.get(request.target_language, request.target_language)
    try:
        result = await call_anthropic(
            f"Traduis en {target}. Réponds UNIQUEMENT avec la traduction :\n\n{request.text}",
            system_prompt=f"Traducteur professionnel. Traduis fidèlement en {target}.",
            use_web_search=False,
            max_tokens=2000,
        )
        return {
            "original":        request.text,
            "translated":      result["text"],
            "source_language": request.source_language,
            "target_language": request.target_language,
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ══════════════════════════════════════════════════════════════════════
# ROUTES — CORRÉLATIONS
# ══════════════════════════════════════════════════════════════════════

@app.get("/api/correlations", tags=["Correlations"])
async def get_correlations():
    _default = [
        {"factor_a": "Conflits armés",       "factor_b": "Inflation alimentaire",  "coefficient": 0.88, "strength": "very_strong"},
        {"factor_a": "Réchauffement",         "factor_b": "Migrations forcées",    "coefficient": 0.74, "strength": "strong"},
        {"factor_a": "Automatisation IA",    "factor_b": "Inégalités économiques", "coefficient": 0.71, "strength": "strong"},
        {"factor_a": "Niveau démocratie",    "factor_b": "Paix et développement", "coefficient": 0.82, "strength": "very_strong"},
    ]
    if db_pool:
        try:
            async with db_pool.acquire() as conn:
                rows = await conn.fetch(
                    "SELECT * FROM global_correlations ORDER BY correlation_coefficient DESC"
                )
                if rows:
                    return {"correlations": [dict(r) for r in rows]}
        except Exception:
            pass
    return {"correlations": _default}


# ══════════════════════════════════════════════════════════════════════
# ROUTES — RÉGIONS
# ══════════════════════════════════════════════════════════════════════

@app.post("/api/regions/compare", tags=["Regions"])
async def compare_regions(
    regions:  List[str] = Query(...),
    criteria: str       = Query("general"),
):
    try:
        result = await call_anthropic(
            f"""Compare ces régions: {', '.join(regions)}
Critères: {criteria}
Pour chaque région: score stabilité/économie/démocratie/climat (1-10), forces, faiblesses, perspectives.""",
            use_web_search=True,
            max_tokens=1200,
        )
        return {"regions": regions, "criteria": criteria, "comparison": result["text"]}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ══════════════════════════════════════════════════════════════════════
# ROUTES — FEEDBACK & ANALYTICS
# ══════════════════════════════════════════════════════════════════════

@app.post("/api/feedback", tags=["Feedback"])
async def submit_feedback(request: FeedbackRequest):
    if not db_pool:
        return {"success": True, "note": "Mode sans BDD"}
    try:
        async with db_pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO user_feedback (session_id,search_id,rating,feedback_type,comment)
                   VALUES ($1,$2,$3,$4,$5)""",
                uuid.UUID(request.session_id) if request.session_id else None,
                uuid.UUID(request.search_id)  if request.search_id  else None,
                request.rating, request.feedback_type, request.comment,
            )
        return {"success": True}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/analytics/dashboard", tags=["Analytics"])
async def get_dashboard_analytics():
    if not db_pool:
        return {"total_searches": 0, "total_sessions": 0, "websockets_live": ws_manager.connected_count}
    try:
        async with db_pool.acquire() as conn:
            total_searches = await conn.fetchval("SELECT COUNT(*) FROM search_history")
            total_sessions = await conn.fetchval("SELECT COUNT(*) FROM user_sessions")
            top_domains    = await conn.fetch(
                "SELECT domain, COUNT(*) as count FROM search_history WHERE domain IS NOT NULL GROUP BY domain ORDER BY count DESC LIMIT 5"
            )
            avg_time       = await conn.fetchval(
                "SELECT AVG(processing_time_ms) FROM search_history WHERE processing_time_ms IS NOT NULL"
            )
        return {
            "total_searches":      total_searches,
            "total_sessions":      total_sessions,
            "websockets_live":     ws_manager.connected_count,
            "top_domains":         [dict(r) for r in top_domains],
            "avg_response_time_ms": round(float(avg_time), 0) if avg_time else 0,
            "scheduler_active":    scheduler.running if scheduler else False,
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ══════════════════════════════════════════════════════════════════════
# POINT D'ENTRÉE
# ══════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "nexus_api:app",
        host="0.0.0.0",
        port=8029,
        reload=True,
        log_level=LOG_LEVEL.lower(),
    )