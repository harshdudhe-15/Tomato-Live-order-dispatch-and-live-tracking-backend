from __future__ import annotations

import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware

from app.api.routes import admin, auth, health, orders, payments, riders, support, tracking
from app.api.routes import eval as eval_routes
from app.core.config import get_settings
from app.core.errors import register_exception_handlers
from app.core.logging import configure_logging, get_logger, request_id_var
from app.core.metrics import HTTP_REQUEST_DURATION, HTTP_REQUESTS_TOTAL
from app.db.redis import close_redis, get_redis_client
from app.db.session import dispose_engine

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    configure_logging(settings.log_level)
    logger.info(
        "Starting Tomato Live API",
        extra={
            "event_type": "startup",
            "app_env": settings.app_env,
            "eval_endpoints": settings.enable_eval_endpoints,
            "batching": settings.enable_batching,
            "surge": settings.enable_surge,
            "rate_limiting": settings.enable_rate_limiting,
        },
    )
    # Warm Redis client lazily
    get_redis_client()
    yield
    await close_redis()
    await dispose_engine()
    logger.info("Tomato Live API shutdown complete", extra={"event_type": "shutdown"})


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title="Tomato Live API",
        description=(
            "Production-ready food delivery order dispatch, geospatial rider tracking, "
            "signed payment webhook processing, SSE live tracking with ETA, and grounded "
            "AI customer support backend."
        ),
        version="1.0.0",
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=lifespan,
    )

    if settings.cors_origins_list:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=settings.cors_origins_list,
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
        )

    @app.middleware("http")
    async def request_context_middleware(request: Request, call_next):
        rid = request.headers.get("X-Request-ID") or str(uuid.uuid4())
        token = request_id_var.set(rid)
        start = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            response.headers["X-Request-ID"] = rid
            return response
        finally:
            elapsed = time.perf_counter() - start
            route = request.scope.get("route")
            path_label = getattr(route, "path", request.url.path)
            HTTP_REQUESTS_TOTAL.labels(
                method=request.method,
                path=path_label,
                status=str(status_code),
            ).inc()
            HTTP_REQUEST_DURATION.labels(method=request.method, path=path_label).observe(elapsed)
            request_id_var.reset(token)

    register_exception_handlers(app)

    # Register routers (exact paths — no /v1 prefix)
    app.include_router(health.router)
    app.include_router(auth.router)
    app.include_router(eval_routes.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(tracking.router)
    app.include_router(support.router)
    app.include_router(admin.router)

    @app.get("/", include_in_schema=False)
    async def root() -> dict:
        return {
            "service": settings.app_name,
            "version": "1.0.0",
            "docs": "/docs",
            "health": "/health",
        }

    return app


app = create_app()
