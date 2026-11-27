"""OpFab acknowledgements (ACK/UNACK events) in Elasticsearch.

OpFab (4.10) publishes every acknowledgement on the durable fanout exchange ``ack``::

    {"type": "ACK" | "UNACK", "cardId": "...", "cardUid": "...", "entitiesAcks": ["<entity id>", ...]}

``entitiesAcks`` holds only the entities of that one acknowledgement, and the message has
no time, so the times stored here are when the retriever handled the event. Each event is
stored in two places:

- ``CardAckUpdater``: the ``acks`` block of the card's own document in the cards index (any process).
- ``SarAckUpdater``: for SAR cards, the ``sar_ack`` document of each TSO, which CSA writes to
  ``csa-reports-YYYYMM`` right after it publishes the SAR (``acknowledged: false``). The SAR card id
  is ``crosa.<time horizon>_<run id>_<version>_<message id>``, and CSA stores the same message id
  as ``sar_message_id``.
"""
from dataclasses import dataclass
from datetime import datetime, timezone

from elasticsearch import ConflictError
from loguru import logger

ACK_EVENT_TYPES = ("ACK", "UNACK")
SAR_PROCESS = "crosa"
# The consumer handles messages in a thread pool, so two acknowledgements of one card can be stored
# at the same time: card document updates apply only to the version read, and are retried on a conflict.
MAX_ATTEMPTS = 3


def is_ack_event(message: dict) -> bool:
    """ACK/UNACK events carry no card and must never be stored as a card document."""
    return isinstance(message, dict) and message.get("type") in ACK_EVENT_TYPES


@dataclass(frozen=True)
class AckEvent:
    type: str
    card_id: str | None
    entities: tuple[str, ...]
    time: datetime

    @classmethod
    def from_message(cls, message: dict, time: datetime | None = None) -> "AckEvent":
        return cls(type=message.get("type"),
                   card_id=message.get("cardId"),
                   # OpFab leaves the field out when it is empty
                   entities=tuple(dict.fromkeys(message.get("entitiesAcks") or [])),
                   time=time or datetime.now(timezone.utc))


class CardAckUpdater:
    """Keeps the ``acks`` block of the card documents::

        "acks": {"entities": [...], "pending": [...], "acknowledged_at": {"<entity id>": "<time>" | null},
                 "last_event": "ACK" | "UNACK", "last_event_at": "<time>"}

    ``pending`` are the recipients (``card.entityRecipients``) that have not acknowledged. Only ``acks``
    changes; a later card event of the same card (UPDATE) replaces the whole document, ``acks`` included.
    """

    def __init__(self, client, cards_index: str):
        self.client = client  # elasticsearch.Elasticsearch
        self.cards_index = cards_index

    def find_documents(self, card_id: str) -> list[dict]:
        """Every stored copy of the card, one per monthly index it was written to."""
        return self.client.search(index=f"{self.cards_index}-*",
                                  query={"ids": {"values": [card_id]}},
                                  seq_no_primary_term=True,
                                  size=10,
                                  ignore_unavailable=True,
                                  allow_no_indices=True)["hits"]["hits"]

    @staticmethod
    def new_acks(source: dict, event: AckEvent) -> dict:
        """The ``acks`` block of one card document after the event."""
        recipients = list((source.get("card") or {}).get("entityRecipients") or [])
        acks = source.get("acks") or {}
        entities = list(acks.get("entities") or [])
        pending = list(acks["pending"] if acks.get("pending") is not None else recipients)
        acknowledged_at = dict(acks.get("acknowledged_at") or {})
        when = event.time.isoformat()

        for entity in event.entities:
            if event.type == "ACK":
                if entity not in entities:
                    entities.append(entity)
                pending = [other for other in pending if other != entity]
                if acknowledged_at.get(entity) is None:
                    # Another user of an entity that already acknowledged keeps the first time
                    acknowledged_at[entity] = when
            else:
                entities = [other for other in entities if other != entity]
                if entity in recipients and entity not in pending:
                    pending.append(entity)
                # null, not removed: a partial update merges objects, so a removed key would stay
                acknowledged_at[entity] = None

        return {"entities": entities, "pending": pending, "acknowledged_at": acknowledged_at,
                "last_event": event.type, "last_event_at": when}

    def handle(self, event: AckEvent) -> int:
        """Applies the event to every stored copy of the card, returns how many were updated."""
        for attempt in range(1, MAX_ATTEMPTS + 1):
            documents = self.find_documents(event.card_id)
            if not documents:
                logger.warning(f"No document of card {event.card_id} in '{self.cards_index}-*': {event.type} not stored on it")
                return 0
            try:
                for document in documents:
                    self.client.update(index=document["_index"],
                                       id=document["_id"],
                                       doc={"acks": self.new_acks(document["_source"], event)},
                                       if_seq_no=document["_seq_no"],
                                       if_primary_term=document["_primary_term"])
                return len(documents)
            except ConflictError:
                # Changed after it was read: apply the event to the newer version. Copies updated before
                # the conflict get the same values again, so retrying is safe.
                if attempt == MAX_ATTEMPTS:
                    raise


class SarAckUpdater:
    """Sets ``acknowledged`` on the ``sar_ack`` documents (one per TSO) of a SAR card."""

    def __init__(self, client, reports_index: str):
        self.client = client  # elasticsearch.Elasticsearch
        self.reports_index = reports_index

    @staticmethod
    def sar_message_id(card_id: str | None) -> str | None:
        """Message id at the end of a SAR card id, None for cards of other processes."""
        prefix = f"{SAR_PROCESS}."
        if not card_id or not card_id.startswith(prefix):
            return None
        return card_id[len(prefix):].rsplit("_", 1)[-1] or None

    def find_documents(self, message_id: str) -> list[dict]:
        # match_phrase gives an exact match on both keyword and dynamic (text) mappings
        return self.client.search(index=f"{self.reports_index}*",
                                  query={"bool": {"filter": [
                                      {"match_phrase": {"report_type": "sar_ack"}},
                                      {"match_phrase": {"sar_message_id": message_id}},
                                  ]}},
                                  size=100,
                                  ignore_unavailable=True,
                                  allow_no_indices=True)["hits"]["hits"]

    @staticmethod
    def ack_fields(document: dict, event: AckEvent) -> dict:
        """Fields to update on one TSO document."""
        fields = {"sar_card_id": event.card_id,
                  "last_ack_event": event.type,
                  "last_ack_event_at": event.time.isoformat()}
        if event.type == "UNACK":
            fields.update({"acknowledged": False, "acknowledged_at": None, "ack_delay_min": None})
        elif not document.get("acknowledged"):
            # Another user of a TSO that already acknowledged keeps the first time
            sent_at = _parse_time(document.get("sar_sent_at"))
            delay = round((event.time - sent_at).total_seconds() / 60, 2) if sent_at else None
            fields.update({"acknowledged": True, "acknowledged_at": event.time.isoformat(), "ack_delay_min": delay})
        return fields

    def handle(self, event: AckEvent) -> int:
        """Updates the documents of the TSOs named in the event, returns how many were updated."""
        message_id = self.sar_message_id(event.card_id)
        if message_id is None:
            return 0

        documents = self.find_documents(message_id)
        if not documents:
            logger.warning(f"No SAR acknowledgement documents in '{self.reports_index}*' for card {event.card_id}: "
                           f"{event.type} of {list(event.entities)} not stored on them")
            return 0

        updated = 0
        for document in documents:
            source = document["_source"]
            if source.get("tso_eic") in event.entities:
                self.client.update(index=document["_index"],
                                   id=document["_id"],
                                   doc=self.ack_fields(source, event),
                                   retry_on_conflict=3)
                updated += 1
        return updated


def _parse_time(value) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
