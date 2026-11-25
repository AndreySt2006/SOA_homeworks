import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Response

from .config import Settings
from .generator import GeneratorRunner
from .kafka_publisher import EventValidationError, KafkaPublisher, PublishError
from .models import MovieEventIn, PublishResponse

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
settings = Settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.publisher = KafkaPublisher(settings)
    app.state.publisher.start()
    generator = None
    if settings.generator_enabled:
        generator = asyncio.create_task(GeneratorRunner(settings, app.state.publisher.publish).run())
    yield
    if generator:
        generator.cancel()
    app.state.publisher.close()


app = FastAPI(title="Movie Service", lifespan=lifespan)


@app.post("/events", response_model=PublishResponse, status_code=201)
async def publish_event(event: MovieEventIn):
    try:
        result = await app.state.publisher.publish(event.to_avro())
    except EventValidationError as exc:
        raise HTTPException(422, str(exc)) from exc
    except PublishError as exc:
        raise HTTPException(503, f"failed to publish event: {exc}") from exc
    return PublishResponse(event_id=event.event_id, partition=result.partition, offset=result.offset)


@app.get("/health")
def health(response: Response):
    if not app.state.publisher.is_healthy():
        response.status_code = 503
        return {"status": "kafka unavailable"}
    return {"status": "ok"}
