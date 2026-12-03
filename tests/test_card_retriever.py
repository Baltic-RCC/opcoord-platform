# -*- coding: utf-8 -*-
"""Unit tests for the card retriever acknowledgement tracking (card_retriever/acks.py).

Elasticsearch is an in-memory fake and OpFab a mock, so these run without network or config/.env:

    python -m unittest discover -s tests -v
"""
import copy
import json
import os
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# Required connection settings; nothing connects.
for key, value in {"ELASTIC_HOST": "https://elastic.test", "ELASTIC_API_KEY": "test",
                   "RMQ_HOST": "rmq.test", "RMQ_USERNAME": "test", "RMQ_PASSWORD": "test"}.items():
    os.environ.setdefault(key, value)

from elasticsearch import ConflictError  # noqa: E402
from loguru import logger  # noqa: E402

from card_retriever.acks import AutoAck, CardAcks, ack_status  # noqa: E402

# handlers.py imports its settings as a top-level module (the worker runs from card_retriever/).
# Other workers have their own top-level 'settings' and 'handlers', so keep theirs untouched.
_saved = {name: sys.modules.pop(name) for name in ("settings", "handlers") if name in sys.modules}
sys.path.insert(0, str(ROOT / "card_retriever"))
try:
    from card_retriever import handlers as retriever_handlers  # noqa: E402
finally:
    sys.path.remove(str(ROOT / "card_retriever"))
    sys.modules.pop("settings", None)
    sys.modules.update(_saved)

logger.remove()

A, B, C, PUBLISHER = "ENTITY_A", "ENTITY_B", "ENTITY_C", "PUBLISHER"
CARD_ID = "process.card-1"
CARD = {"id": CARD_ID, "uid": "uid-1", "publisher": PUBLISHER, "entityRecipients": [PUBLISHER, A, B, C]}
NOVEMBER, DECEMBER = "cards-202611", "cards-202612"
T1 = "2026-12-01T08:00:00+00:00"


class FakeElastic:
    """In-memory Elasticsearch client: documents by (index, id), each with a sequence number."""

    def __init__(self):
        self.documents = {}
        self.conflicts = 0  # how many next writes fail, as if another writer changed the document first
        self.auto_ack_hits = []
        self.auto_ack_query = None

    def put(self, index, id, source):
        seq_no = self.documents.get((index, id), (-1, None))[0] + 1
        self.documents[(index, id)] = (seq_no, copy.deepcopy(source))

    def acks(self, index=DECEMBER):
        return self.documents[(index, CARD_ID)][1]["acks"]

    def search(self, index, query, **kwargs):
        if "ids" not in query:  # AutoAck search
            self.auto_ack_query = query
            return {"hits": {"hits": self.auto_ack_hits}}
        return {"hits": {"hits": [{"_index": i, "_id": d} for (i, d) in self.documents if d in query["ids"]["values"]]}}

    def get(self, index, id):
        seq_no, source = self.documents[(index, id)]
        return {"_index": index, "_id": id, "_source": copy.deepcopy(source), "_seq_no": seq_no, "_primary_term": 1}

    def index(self, index, id, document, if_seq_no, if_primary_term):
        if self.conflicts:
            self.conflicts -= 1
            self.put(index, id, self.documents[(index, id)][1])
            raise ConflictError("version_conflict_engine_exception", meta=mock.Mock(status=409), body={})
        assert if_seq_no == self.documents[(index, id)][0], "write must be conditional on the version read"
        self.put(index, id, document)


def stored(acks=None, card=CARD, index=DECEMBER):
    """Fake Elasticsearch with one card document."""
    client = FakeElastic()
    source = {"type": "ADD", "cardId": CARD_ID, "card": card}
    if acks is not None:
        source["acks"] = acks
    client.put(index, CARD_ID, source)
    return client


def ack_event(entities, event_type="ACK"):
    return {"type": event_type, "cardId": CARD_ID, "cardUid": "uid-1", "entitiesAcks": entities}


class TestAckStatus(unittest.TestCase):

    def test_every_recipient_but_the_publisher_is_expected(self):
        self.assertEqual(ack_status(CARD, {}), {"acknowledged": [], "not_acknowledged": [A, B, C],
                                                "acknowledged_at": {}, "auto_acknowledged": []})

    def test_publisher_acknowledgement_is_not_counted(self):
        status = ack_status(CARD, {A: T1, PUBLISHER: T1})
        self.assertEqual((status["acknowledged"], status["acknowledged_at"]), ([A], {A: T1}))


class TestAcknowledgementEvents(unittest.TestCase):

    def test_ack_is_stored_with_its_time(self):
        client = stored(ack_status(CARD, {}))
        self.assertEqual(CardAcks(client, "cards").on_ack(ack_event([A])), 1)
        acks = client.acks()
        self.assertEqual((acks["acknowledged"], acks["not_acknowledged"]), ([A], [B, C]))
        self.assertIsNotNone(acks["acknowledged_at"][A])

    def test_repeated_ack_keeps_the_first_time(self):
        client = stored(ack_status(CARD, {A: T1}))
        CardAcks(client, "cards").on_ack(ack_event([A]))
        self.assertEqual(client.acks(), ack_status(CARD, {A: T1}))

    def test_unack(self):
        client = stored(ack_status(CARD, {A: T1, B: T1}, [B]))
        CardAcks(client, "cards").on_ack(ack_event([B], "UNACK"))
        self.assertEqual(client.acks(), ack_status(CARD, {A: T1}))

    def test_card_stored_before_tracking_starts_from_its_acks(self):
        client = stored(card={**CARD, "entitiesAcks": [A]})
        CardAcks(client, "cards").on_ack(ack_event([B]))
        self.assertEqual((client.acks()["acknowledged"], client.acks()["acknowledged_at"][A]), ([A, B], None))

    def test_card_in_two_monthly_indices(self):
        client = stored(ack_status(CARD, {}), index=NOVEMBER)
        client.put(DECEMBER, CARD_ID, {"cardId": CARD_ID, "card": CARD, "acks": ack_status(CARD, {})})
        self.assertEqual(CardAcks(client, "cards").on_ack(ack_event([A])), 2)
        self.assertEqual(client.acks(NOVEMBER)["acknowledged"], [A])
        self.assertEqual(client.acks(DECEMBER)["acknowledged"], [A])

    def test_card_not_found(self):
        self.assertEqual(CardAcks(FakeElastic(), "cards").on_ack(ack_event([A])), 0)

    def test_document_changed_meanwhile_is_read_again(self):
        client = stored(ack_status(CARD, {}))
        client.conflicts = 1
        CardAcks(client, "cards").on_ack(ack_event([A]))
        self.assertEqual(client.acks()["acknowledged"], [A])

    def test_conflict_on_every_attempt_is_raised(self):
        client = stored(ack_status(CARD, {}))
        client.conflicts = 3
        with self.assertRaises(ConflictError):
            CardAcks(client, "cards").on_ack(ack_event([A]))


class TestCardEvents(unittest.TestCase):

    def test_new_card(self):
        card_json = CardAcks(FakeElastic(), "cards").on_card({"type": "ADD", "cardId": CARD_ID, "card": CARD})
        self.assertEqual(card_json["acks"], ack_status(CARD, {}))

    def test_update_keeps_only_the_acks_the_card_keeps_with_their_times(self):
        client = stored(ack_status(CARD, {A: T1, B: T1}))
        updated = {**CARD, "entitiesAcks": [A]}  # OpFab reset the others
        card_json = CardAcks(client, "cards").on_card({"type": "UPDATE", "cardId": CARD_ID, "card": updated})
        self.assertEqual(card_json["acks"], ack_status(CARD, {A: T1}))

    def test_deleted_card_keeps_its_last_status(self):
        client = stored(ack_status(CARD, {A: T1, B: T1}))
        card_json = CardAcks(client, "cards").on_card({"type": "DELETE", "cardId": CARD_ID, "card": CARD})
        self.assertEqual(card_json["acks"], ack_status(CARD, {A: T1, B: T1}))


class TestTrackedCards(unittest.TestCase):
    """Response cards and cards of untracked processes get no status and keep none."""

    RESPONSE = {**CARD, "parentCardId": "process.parent-1"}

    def test_response_card_gets_no_status(self):
        card_json = CardAcks(FakeElastic(), "cards").on_card({"type": "ADD", "cardId": CARD_ID, "card": self.RESPONSE})
        self.assertNotIn("acks", card_json)

    def test_only_the_listed_processes_get_a_status(self):
        card_acks = CardAcks(FakeElastic(), "cards", ["process_a"])
        tracked = card_acks.on_card({"type": "ADD", "cardId": CARD_ID, "card": {**CARD, "process": "process_a"}})
        other = card_acks.on_card({"type": "ADD", "cardId": CARD_ID, "card": {**CARD, "process": "process_b"}})
        self.assertEqual((tracked["acks"], "acks" in other), (ack_status(CARD, {}), False))

    def test_ack_of_a_response_card_is_not_stored(self):
        client = stored(card=self.RESPONSE)
        self.assertEqual(CardAcks(client, "cards").on_ack(ack_event([A])), 0)
        self.assertNotIn("acks", client.documents[(DECEMBER, CARD_ID)][1])

    def test_ack_of_an_untracked_process_is_not_stored(self):
        client = stored(card={**CARD, "process": "process_b"})
        self.assertEqual(CardAcks(client, "cards", ["process_a"]).on_ack(ack_event([A])), 0)
        self.assertNotIn("acks", client.documents[(DECEMBER, CARD_ID)][1])


class TestRetrieverRouting(unittest.TestCase):

    def handler(self, client):
        with mock.patch.object(retriever_handlers.elastic, "Elastic"):
            handler = retriever_handlers.RootRetrievingHandler()
        handler.acks = CardAcks(client, "cards")
        return handler

    def test_card_event_is_stored_with_its_status(self):
        handler = self.handler(FakeElastic())
        handler.handle(json.dumps({"type": "ADD", "cardId": CARD_ID, "card": CARD}), None)
        stored_json = handler.elastic.send_to_elastic.call_args.kwargs["json_message"]
        self.assertEqual(stored_json["acks"]["not_acknowledged"], [A, B, C])

    def test_ack_event_only_updates_the_status(self):
        client = stored(ack_status(CARD, {}))
        handler = self.handler(client)
        handler.handle(json.dumps(ack_event([A])), None)
        handler.elastic.send_to_elastic.assert_not_called()
        self.assertEqual(client.acks()["acknowledged"], [A])


class TestAutoAck(unittest.TestCase):

    NOW = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

    def setUp(self):
        self.client = stored(ack_status(CARD, {A: T1}))
        self.client.auto_ack_hits = [{"_id": CARD_ID, "_source": {"card": {"uid": "uid-1"},
                                                                   "acks": {"not_acknowledged": [B, C]}}}]
        self.opfab = mock.Mock(base_url="https://opfab.test")
        self.auto_ack = AutoAck(CardAcks(self.client, "cards"), self.opfab, "Europe/Paris")

    def test_looks_for_the_previous_days_cards_in_the_time_zone(self):
        self.auto_ack.run_once(now=self.NOW)
        window = self.client.auto_ack_query["bool"]["filter"][0]["range"]["card.startDate"]
        self.assertEqual(window, {  # 30 Nov 00:00 to 1 Dec 00:00 in Paris (UTC+1)
            "gte": int(datetime(2026, 11, 29, 23, 0, tzinfo=timezone.utc).timestamp() * 1000),
            "lt": int(datetime(2026, 11, 30, 23, 0, tzinfo=timezone.utc).timestamp() * 1000)})

    def test_acknowledges_in_opfab_and_marks_the_entities(self):
        self.assertEqual(self.auto_ack.run_once(now=self.NOW), 1)
        self.opfab.request.assert_called_once_with(
            "POST", "https://opfab.test/cardspub/cards/userAcknowledgement/uid-1", json=[B, C])
        acks = self.client.acks()
        self.assertEqual((acks["acknowledged"], acks["auto_acknowledged"]), ([A, B, C], [B, C]))

    def test_opfab_failure_is_not_marked(self):
        self.opfab.request.side_effect = RuntimeError("403")
        self.assertEqual(self.auto_ack.run_once(now=self.NOW), 0)
        self.assertEqual(self.client.acks(), ack_status(CARD, {A: T1}))

    def test_untracked_cards_are_not_acknowledged(self):
        self.client.auto_ack_hits[0]["_source"]["card"]["process"] = "process_b"  # status stored before filtering
        auto_ack = AutoAck(CardAcks(self.client, "cards", ["process_a"]), self.opfab)
        self.assertEqual(auto_ack.run_once(now=self.NOW), 0)
        self.opfab.request.assert_not_called()

    def test_opfab_ack_event_after_the_mark_changes_nothing(self):
        self.auto_ack.run_once(now=self.NOW)
        before = copy.deepcopy(self.client.acks())
        CardAcks(self.client, "cards").on_ack(ack_event([B, C]))
        self.assertEqual(self.client.acks(), before)


if __name__ == "__main__":
    unittest.main()
