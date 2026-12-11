"""Consommateur Kafka asynchrone -> SQLite (`data/corvale_history.db`).

Peut tourner en tâche de fond dans `engine.py` (lifespan) OU en processus autonome :
    python kafka_to_sqlite.py

Lit tous les topics `fievre.*` (y compris `fievre.dlq`) depuis le début (`earliest`)
et alimente `corvale_history.db` sans doublon grâce à la contrainte `(topic, partition, offset)`.
"""
import asyncio
import json
import os

from history_store import HistoryStore

try:
    from aiokafka import AIOKafkaConsumer
except ImportError:
    AIOKafkaConsumer = None


class KafkaSQLiteSink:
    def __init__(self, store: HistoryStore, bootstrap: str, topics: list[str], group_id: str = "corvale-sqlite-sink-v1"):
        self.store = store
        self.bootstrap = bootstrap
        self.topics = list(topics)
        self.group_id = group_id
        self.consumer = None
        self.task = None
        self.ingested = 0
        self.errors = 0
        self.running = False

    async def start(self) -> None:
        if AIOKafkaConsumer is None:
            print("[SQLITE-SINK] aiokafka absent -> consommateur désactivé", flush=True)
            return
        self.running = True
        self.task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        self.running = False
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
        if self.consumer:
            try:
                await self.consumer.stop()
            except Exception:
                pass
        self.consumer = None

    async def _run(self) -> None:
        for attempt in range(1, 20):
            if not self.running:
                return
            try:
                cons = AIOKafkaConsumer(
                    *self.topics,
                    bootstrap_servers=self.bootstrap,
                    group_id=self.group_id,
                    auto_offset_reset="earliest",
                    enable_auto_commit=True,
                )
                await cons.start()
                self.consumer = cons
                print(
                    f"[SQLITE-SINK] Consommateur Kafka actif ({len(self.topics)} topics) -> {self.store.db_path.name}",
                    flush=True,
                )
                break
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if attempt in (1, 5, 10):
                    print(f"[SQLITE-SINK] Attente broker ({attempt}/20) : {type(e).__name__}", flush=True)
                await asyncio.sleep(2.0)

        if self.consumer is None:
            print("[SQLITE-SINK] Impossible de connecter le consommateur Kafka", flush=True)
            return

        try:
            async for msg in self.consumer:
                try:
                    rec = json.loads(msg.value.decode("utf-8"))
                    inserted = self.store.ingest_kafka_record(
                        topic=msg.topic,
                        partition=msg.partition,
                        offset=msg.offset,
                        record=rec,
                    )
                    if inserted:
                        self.ingested += 1
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    self.errors += 1
                    if self.errors <= 5:
                        print(f"[SQLITE-SINK] Erreur ingestion ({msg.topic}): {type(e).__name__} {e}", flush=True)
        except asyncio.CancelledError:
            raise


if __name__ == "__main__":
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    prefix = os.getenv("KAFKA_TOPIC_PREFIX", "fievre")
    topics = [
        f"{prefix}.epidemiologie",
        f"{prefix}.deplacements",
        f"{prefix}.dialogues",
        f"{prefix}.llm",
        f"{prefix}.metriques",
        f"{prefix}.dlq",
    ]
    store = HistoryStore()
    sink = KafkaSQLiteSink(store, bootstrap, topics)

    async def _main():
        await sink.start()
        try:
            while True:
                await asyncio.sleep(5)
                print(f"[SQLITE-SINK] ingérés={sink.ingested} erreurs={sink.errors}", flush=True)
        except KeyboardInterrupt:
            pass
        finally:
            await sink.stop()
            store.close()

    asyncio.run(_main())
