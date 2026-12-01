# -*- coding: utf-8 -*-
"""Unit tests for the card retriever acknowledgement status and auto-ack. Elastic and OpFab are mocked, so no
network or config/.env:

    python -m unittest discover -s tests -v
"""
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

# Required connection settings; nothing connects, Elastic is a mock.
for key, value in {"ELASTIC_HOST": "https://elastic.test", "ELASTIC_API_KEY": "test",
                   "RMQ_HOST": "rmq.test", "RMQ_USERNAME": "test", "RMQ_PASSWORD": "test"}.items():
    os.environ.setdefault(key, value)

from loguru import logger  # noqa: E402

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

LT, EE, LV, RCC = "10X1001A1001A55Y", "10X1001A1001A39W", "10X1001A1001B54W", "38X-BALTIC-RSC-H"
CARD_ID = "crosa.1D_00_3_6f1c2a9e"
CARD = {"id": CARD_ID, "publisher": RCC, "entityRecipients": [RCC, EE, LT, LV]}


def make_handler(documents=()):
    with mock.patch.object(retriever_handlers.elastic, "Elastic"):
        handler = retriever_handlers.RootRetrievingHandler()
    handler.elastic.get_docs_by_query.return_value = list(documents)
    return handler


def document(acks=None, card=CARD):
    source = {"cardId": CARD_ID, "card": card}
    if acks is not None:
        source["acks"] = acks
    return {"_index": "dev-opcoord-cards-202612", "_id": CARD_ID, "_source": source}


def ack(entities, event_type="ACK"):
    return json.dumps({"type": event_type, "cardId": CARD_ID, "cardUid": "uid-1", "entitiesAcks": entities})


def status(acknowledged, not_acknowledged):
    return {"acknowledged": acknowledged, "not_acknowledged": not_acknowledged}


class TestCardEvents(unittest.TestCase):

    def stored(self, card):
        handler = make_handler()
        handler.handle(json.dumps({"type": "ADD", "cardId": CARD_ID, "card": card}), None)
        return handler.elastic.send_to_elastic.call_args.kwargs["json_message"]

    def test_new_card_is_not_acknowledged_by_any_tso(self):
        self.assertEqual(self.stored(CARD)["acks"], status([], [EE, LT, LV]))

    def test_card_that_comes_with_acknowledgements(self):
        self.assertEqual(self.stored({**CARD, "entitiesAcks": [LT, RCC]})["acks"], status([LT], [EE, LV]))


class TestAckEvents(unittest.TestCase):

    def new_status(self, message, documents):
        handler = make_handler(documents)
        handler.handle(message, None)
        handler.elastic.send_to_elastic.assert_not_called()  # an ack never replaces the card document
        return handler.elastic.client.update

    def test_tso_ack(self):
        update = self.new_status(ack([LT]), [document(status([], [EE, LT, LV]))])
        update.assert_called_once_with(index="dev-opcoord-cards-202612", id=CARD_ID,
                                       doc={"acks": status([LT], [EE, LV])}, retry_on_conflict=3)

    def test_second_tso_ack_keeps_the_first(self):
        update = self.new_status(ack([EE]), [document(status([LT], [EE, LV]))])
        self.assertEqual(update.call_args.kwargs["doc"]["acks"], status([EE, LT], [LV]))

    def test_unack(self):
        update = self.new_status(ack([LT], "UNACK"), [document(status([EE, LT], [LV]))])
        self.assertEqual(update.call_args.kwargs["doc"]["acks"], status([EE], [LT, LV]))

    def test_publisher_ack_does_not_change_tso_status(self):
        update = self.new_status(ack([RCC]), [document(status([], [EE, LT, LV]))])
        self.assertEqual(update.call_args.kwargs["doc"]["acks"], status([], [EE, LT, LV]))

    def test_card_stored_without_acks(self):
        update = self.new_status(ack([LT]), [document(card={**CARD, "entitiesAcks": [EE]})])
        self.assertEqual(update.call_args.kwargs["doc"]["acks"], status([EE, LT], [LV]))

    def test_card_not_in_elastic(self):
        update = self.new_status(ack([LT]), [])
        update.assert_not_called()

    def test_card_is_searched_in_all_monthly_indices(self):
        handler = make_handler()
        handler.handle(ack([LT]), None)
        handler.elastic.get_docs_by_query.assert_called_once_with(
            index=f"{retriever_handlers.conf.retriever.cards_index}-*",
            query={"ids": {"values": [CARD_ID]}}, return_df=False)


class TestAutoAck(unittest.TestCase):

    NOW = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

    def run_auto_ack(self, documents, opfab_error=None):
        handler = make_handler(documents)
        opfab = mock.Mock(base_url="https://opfab.test")
        opfab.request.side_effect = opfab_error
        handler.auto_ack_yesterday(opfab, now=self.NOW)
        return handler, opfab

    def test_looks_for_yesterdays_not_acknowledged_cards_in_vilnius_time(self):
        handler, _ = self.run_auto_ack([])
        query = handler.elastic.get_docs_by_query.call_args.kwargs["query"]["bool"]
        self.assertEqual(query["filter"][0]["range"]["card.startDate"], {
            "gte": int(datetime(2026, 11, 29, 22, 0, tzinfo=timezone.utc).timestamp() * 1000),  # 30 Nov 00:00 Vilnius
            "lt": int(datetime(2026, 11, 30, 22, 0, tzinfo=timezone.utc).timestamp() * 1000)})
        self.assertEqual(query["filter"][1], {"exists": {"field": "acks.not_acknowledged"}})

    def test_acks_in_opfab_for_the_tsos_that_did_not_and_marks_them(self):
        card = {**CARD, "uid": "uid-1"}
        handler, opfab = self.run_auto_ack([document(status([LT], [EE, LV]), card=card)])
        opfab.request.assert_called_once_with(
            "POST", "https://opfab.test/cardspub/cards/userAcknowledgement/uid-1", json=[EE, LV])
        handler.elastic.client.update.assert_called_once_with(
            index="dev-opcoord-cards-202612", id=CARD_ID, doc={"acks": {"auto_acknowledged": [EE, LV]}},
            retry_on_conflict=3)

    def test_opfab_failure_is_not_marked(self):
        card = {**CARD, "uid": "uid-1"}
        handler, _ = self.run_auto_ack([document(status([], [EE, LT, LV]), card=card)], RuntimeError("403"))
        handler.elastic.client.update.assert_not_called()


if __name__ == "__main__":
    unittest.main()
