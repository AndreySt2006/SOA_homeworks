import asyncio
import logging
import math
import random
import uuid
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone

log = logging.getLogger("producer.generator")

DEVICES = ["MOBILE", "DESKTOP", "TV", "TABLET"]


@dataclass
class SimUser:
    user_id: str
    first_day: date
    device: str
    loyalty: float


class EventGenerator:
    def __init__(self, rng: random.Random, n_movies: int = 60):
        self.rng = rng
        self.movies = [f"movie-{i:04d}" for i in range(1, n_movies + 1)]
        self.movie_weights = [1 / i**1.1 for i in range(1, n_movies + 1)]  # Zipf-like popularity
        self.durations = {m: rng.randint(80, 170) * 60 for m in self.movies}
        self.users: list[SimUser] = []

    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def new_user(self, first_day: date) -> SimUser:
        user = SimUser(f"user-{self._uuid()[:13]}", first_day,
                       self.rng.choices(DEVICES, [0.45, 0.25, 0.22, 0.08])[0], self.rng.betavariate(2, 3))
        self.users.append(user)
        return user

    def return_probability(self, user: SimUser, day: date) -> float:
        age = (day - user.first_day).days
        if age <= 0:
            return float(age == 0)
        return min(0.95, 0.12 + 0.75 * user.loyalty * math.exp(-age / 5))

    def session_events(self, user: SimUser, start: datetime) -> list[dict]:
        rng = self.rng
        session_id = self._uuid()
        device = user.device if rng.random() < 0.85 else rng.choice(DEVICES)
        movie = rng.choices(self.movies, self.movie_weights)[0]
        duration = self.durations[movie]
        t, progress, events = start, 0, []

        def emit(event_type, progress):
            events.append({"event_id": self._uuid(), "user_id": user.user_id, "movie_id": movie,
                           "event_type": event_type, "timestamp": t, "device_type": device,
                           "session_id": session_id, "progress_seconds": progress})

        if rng.random() < 0.35:
            emit("SEARCHED", None)
            t += timedelta(seconds=rng.randint(5, 90))
        emit("VIEW_STARTED", 0)
        while True:
            chunk = min(rng.randint(5 * 60, 45 * 60), duration - progress)
            t += timedelta(seconds=chunk)
            progress += chunk
            if progress == duration:
                emit("VIEW_FINISHED", progress)
                if rng.random() < 0.35:
                    t += timedelta(seconds=rng.randint(2, 60))
                    emit("LIKED", None)
                return events
            emit("VIEW_PAUSED", progress)
            if rng.random() < 0.18:
                return events
            t += timedelta(seconds=rng.randint(30, 15 * 60))
            emit("VIEW_RESUMED", progress)

    def day_sessions(self, day: date) -> list[list[dict]]:
        """One ordered event list per active user."""
        result = []
        day_start = datetime.combine(day, time(), tzinfo=timezone.utc)
        for user in self.users:
            if self.rng.random() >= self.return_probability(user, day):
                continue
            starts = sorted(self.rng.uniform(6 * 3600, 20 * 3600) for _ in range(1 if self.rng.random() < 0.7 else 2))
            events, last_end = [], day_start
            for offset in starts:
                session = self.session_events(user, max(day_start + timedelta(seconds=offset), last_end + timedelta(minutes=5)))
                events += session
                last_end = session[-1]["timestamp"]
            result.append(events)
        return result


class GeneratorRunner:
    def __init__(self, settings, publish):
        self.settings = settings
        self.publish = publish
        self.gen = EventGenerator(random.Random(settings.generator_seed))
        self._sem = asyncio.Semaphore(50)

    async def _publish_sequence(self, events, live=False):
        # one user's events in order: same key -> same partition -> order preserved
        async with self._sem:
            for prev, event in zip([None] + events, events):
                if live:
                    if prev:
                        await asyncio.sleep(min((event["timestamp"] - prev["timestamp"]).total_seconds()
                                                / self.settings.generator_time_scale, 30))
                    event = {**event, "timestamp": datetime.now(timezone.utc)}
                try:
                    await self.publish(event)
                except Exception as exc:
                    log.error("generator dropped the rest of session %s: %s", event["session_id"], exc)
                    return

    async def backfill(self):
        marker = self.settings.generator_state_dir / "backfill.done"
        done = marker.exists()  # users are still re-created from the seed so live traffic reuses them
        today = datetime.now(timezone.utc).date()
        for k in range(self.settings.generator_backfill_days, 0, -1):
            day = today - timedelta(days=k)
            for _ in range(self.settings.generator_new_users_per_day):
                self.gen.new_user(day)
            sessions = self.gen.day_sessions(day)
            if not done:
                await asyncio.gather(*(self._publish_sequence(s) for s in sessions))
                log.info("backfill day=%s active_users=%d", day, len(sessions))
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.touch()

    async def run(self):
        await self.backfill()
        tasks = set()
        while True:
            rng = self.gen.rng
            today = datetime.now(timezone.utc).date()
            user = self.gen.new_user(today) if not self.gen.users or rng.random() < 0.15 else rng.choice(self.gen.users)
            task = asyncio.create_task(self._publish_sequence(self.gen.session_events(user, datetime.now(timezone.utc)), live=True))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
            await asyncio.sleep(60 / self.settings.generator_sessions_per_minute * rng.uniform(0.5, 1.5))
