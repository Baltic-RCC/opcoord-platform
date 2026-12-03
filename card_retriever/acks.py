"""
Acknowledgement status of OpFab cards, kept on their Elasticsearch documents.

OpFab sends card events (ADD, UPDATE, DELETE) to its RabbitMQ exchange 'card', and acknowledgement events to its
exchange 'ack'. An acknowledgement event holds only the entities of that one acknowledgement:

    {"type": "ACK" | "UNACK", "cardId": "...", "cardUid": "...", "entitiesAcks": ["ENTITY_A"]}

CardAcks keeps the whole status on the card document. Response cards (child cards, which answer a card) are not
tracked, and the tracked processes can be limited. The entities expected to acknowledge are the card's entity
recipients, except its publisher:

    "acks": {
        "acknowledged": ["ENTITY_A"],
        "not_acknowledged": ["ENTITY_B", "ENTITY_C"],
        "acknowledged_at": {"ENTITY_A": "2026-12-02T08:15:00+00:00"},
        "auto_acknowledged": []
    }

AutoAck is optional: it acknowledges the previous day's cards for the entities that did not.
"""
import threading
import time
from datetime import datetime, timedelta, timezone

import pytz
from elasticsearch import ConflictError
from loguru import logger

ACK_EVENTS = ("ACK", "UNACK")


def ack_status(card: dict, acknowledged_at: dict, auto_acknowledged=()) -> dict:
    """The 'acks' block of a card, from the entities that acknowledged it (entity: time, None when unknown)."""
    expected = [entity for entity in dict.fromkeys(card.get("entityRecipients") or [])
                if entity != card.get("publisher")]
    acknowledged = [entity for entity in expected if entity in acknowledged_at]
    return {"acknowledged": acknowledged,
            "not_acknowledged": [entity for entity in expected if entity not in acknowledged_at],
            "acknowledged_at": {entity: acknowledged_at[entity] for entity in acknowledged},
            "auto_acknowledged": [entity for entity in acknowledged if entity in auto_acknowledged]}


class CardAcks:
    """
    Keeps the 'acks' block of the card documents up to date.

    Card documents are in monthly indices '<index>-YYYYMM'. Every change is a read and a conditional write, so
    several writers (retriever replicas, AutoAck) never overwrite each other, and repeating a change (a message
    delivered twice) changes nothing.

    Only the cards of the given processes are tracked (all processes when none are given), and never response
    cards. Untracked cards get no 'acks' block, so AutoAck never acknowledges them.
    """

    def __init__(self, client, index: str, processes=(), max_attempts: int = 3):
        self.client = client
        self.index = index
        self.processes = set(processes or ())
        self.max_attempts = max_attempts

    def tracks(self, card) -> bool:
        """Whether the acknowledgements of the card are tracked: not a response card, and of a tracked process."""
        return (isinstance(card, dict) and not card.get("parentCardId")
                and (not self.processes or card.get("process") in self.processes))

    def on_card(self, card_json: dict) -> dict:
        """
        Card event: adds the status to the card before it is stored. OpFab resets acknowledgements on an update
        (except the ones the card keeps), so only the kept ones and their known times stay. A deleted card keeps
        its last status.
        """
        card = card_json.get("card")
        if not self.tracks(card):
            return card_json

        indices = self._indices(card_json.get("cardId"))
        previous = (self.client.get(index=indices[0], id=card_json["cardId"])["_source"].get("acks") or {}) if indices else {}
        if card_json.get("type") == "DELETE" and previous:
            card_json["acks"] = previous
        else:
            times = previous.get("acknowledged_at") or {}
            card_json["acks"] = ack_status(card, {entity: times.get(entity) for entity in card.get("entitiesAcks") or []},
                                           previous.get("auto_acknowledged") or [])
        return card_json

    def on_ack(self, event: dict) -> int:
        """Acknowledgement event: updates the status of its card. Returns the number of documents updated."""
        return self.acknowledge(event.get("cardId"), event.get("entitiesAcks") or [], event.get("type") == "ACK")

    def acknowledge(self, card_id: str, entities: list, acknowledged: bool = True, auto: bool = False) -> int:
        """
        Acknowledges the card for the entities (or cancels it), on every document of the card. Returns the number
        of documents updated.
        """
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        indices = self._indices(card_id)
        if not indices:
            logger.warning(f"Card {card_id} not found in {self.index}-*, acknowledgement not stored")

        updated = 0
        for index in indices:
            for attempt in range(1, self.max_attempts + 1):
                document = self.client.get(index=index, id=card_id)  # real time, unlike search
                source = document["_source"]
                if not self.tracks(source.get("card")):
                    logger.info(f"Card {card_id} is not tracked (response card or other process), "
                                f"acknowledgement not stored")
                    break
                source["acks"] = self._changed(source, entities, acknowledged, auto, now)
                try:
                    self.client.index(index=index, id=card_id, document=source,
                                      if_seq_no=document["_seq_no"], if_primary_term=document["_primary_term"])
                    updated += 1
                    break
                except ConflictError:
                    if attempt == self.max_attempts:
                        raise
                    logger.info(f"Card {card_id} changed while updating its acknowledgements, reading it again")
        return updated

    def _indices(self, card_id: str | None) -> list:
        """Indices with a document of the card, newest first (a card updated in a later month is in two)."""
        if not card_id:
            return []
        hits = self.client.search(index=f"{self.index}-*", query={"ids": {"values": [card_id]}}, source=False,
                                  ignore_unavailable=True, allow_no_indices=True)["hits"]["hits"]
        return sorted({hit["_index"] for hit in hits}, reverse=True)

    @staticmethod
    def _changed(source: dict, entities: list, acknowledged: bool, auto: bool, now: str) -> dict:
        card, acks = source.get("card") or {}, source.get("acks") or {}
        times = acks.get("acknowledged_at")
        # A card stored before acknowledgements were tracked starts from the ones that came with it
        times = dict.fromkeys(card.get("entitiesAcks") or []) if times is None else dict(times)
        auto_entities = set(acks.get("auto_acknowledged") or [])
        for entity in entities:
            if acknowledged:
                times.setdefault(entity, now)  # the first acknowledgement time is kept
            else:
                times.pop(entity, None)
        if auto:
            auto_entities.update(entities)
        return ack_status(card, times, auto_entities)


class AutoAck:
    """
    Optional automatic acknowledgement. Each run acknowledges in OpFab the cards that started the previous day (in
    the given time zone), for the entities that did not acknowledge them, and lists those entities in
    'acks.auto_acknowledged'. The OpFab user needs to be a member of these entities.

    To remove the feature: delete this class and start_auto_ack, the 'auto_ack' settings and their lines in worker.py.
    """

    def __init__(self, card_acks: CardAcks, opfab_session, timezone_name: str = "UTC"):
        self.card_acks = card_acks
        self.opfab = opfab_session
        self.timezone = pytz.timezone(timezone_name)

    def run_once(self, now: datetime | None = None) -> int:
        """Acknowledges the previous day's cards. Returns the number of cards acknowledged."""
        today = (now or datetime.now(timezone.utc)).astimezone(self.timezone).date()
        start, end = (int(self.timezone.localize(datetime.combine(day, datetime.min.time())).timestamp() * 1000)
                      for day in (today - timedelta(days=1), today))
        query = {"bool": {"filter": [{"range": {"card.startDate": {"gte": start, "lt": end}}},
                                     {"exists": {"field": "acks.not_acknowledged"}}]}}
        hits = self.card_acks.client.search(index=f"{self.card_acks.index}-*", query=query, size=1000,
                                            source=["card.uid", "card.process", "card.parentCardId",
                                                    "acks.not_acknowledged"],
                                            ignore_unavailable=True, allow_no_indices=True)["hits"]["hits"]
        # Documents stored while the tracked processes were different can still have an 'acks' block
        hits = [hit for hit in hits if self.card_acks.tracks(hit["_source"].get("card"))]
        done = 0
        for hit in hits:
            entities = hit["_source"]["acks"]["not_acknowledged"]
            try:
                self.opfab.request("POST", f"{self.opfab.base_url}/cardspub/cards/userAcknowledgement/"
                                           f"{hit['_source']['card']['uid']}", json=entities)
                self.card_acks.acknowledge(hit["_id"], entities, auto=True)
                done += 1
            except Exception as e:
                logger.warning(f"Auto-acknowledgement of card {hit['_id']} failed: {e}")
        logger.info(f"Auto-acknowledged {done} of {len(hits)} cards of {today - timedelta(days=1)}")
        return done

    def run_forever(self, interval_minutes: int = 60):
        while True:
            try:
                self.run_once()
            except Exception as e:
                logger.error(f"Auto-acknowledgement failed: {e}")
            time.sleep(interval_minutes * 60)


def start_auto_ack(card_acks: CardAcks, timezone_name: str, interval_minutes: int):
    """Starts AutoAck in a background thread, so it never blocks or stops the storing of cards."""
    try:
        from integrations import opfab  # needs the OPFAB_ settings, so it is imported only when the feature is on
        auto_ack = AutoAck(card_acks, opfab.AuthenticatedSession(), timezone_name)
    except Exception as e:
        logger.error(f"Auto-acknowledgement not started: {e}")
        return
    threading.Thread(target=auto_ack.run_forever, args=(interval_minutes,), name="auto-ack", daemon=True).start()
