# -*- coding: utf-8 -*-
"""Unit tests for the card retriever: acknowledgements on card and SAR documents, and event routing.

Elastic is mocked, so these run without network or config/.env:

    python -m unittest discover -s tests -v
"""
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# Required connection settings; nothing connects, the clients are mocks.
for key, value in {"ELASTIC_HOST": "https://elastic.test", "ELASTIC_API_KEY": "test",
                   "RMQ_HOST": "rmq.test", "RMQ_USERNAME": "test", "RMQ_PASSWORD": "test"}.items():
    os.environ.setdefault(key, value)

from elasticsearch import ConflictError  # noqa: E402
from loguru import logger  # noqa: E402

from card_retriever.acks import AckEvent, CardAckUpdater, SarAckUpdater, is_ack_event  # noqa: E402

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
RECIPIENTS = [RCC, EE, LT, LV]
MESSAGE_ID = "6f1c2a9e-3b7d-4c55-9a1e-0d2f4b6c8e10"
CARD_ID = f"crosa.1D_00_3_{MESSAGE_ID}"
CARD_INDEX = "dev-opcoord-cards-202611"
SENT_AT = datetime(2026, 11, 25, 9, 0, tzinfo=timezone.utc)
T1 = SENT_AT + timedelta(minutes=12, seconds=30)
T2 = SENT_AT + timedelta(minutes=30)


def ack(entities, event_type="ACK", card_id=CARD_ID):
    return {"type": event_type, "cardId": card_id, "cardUid": "uid-1", "entitiesAcks": entities}


def event(entities, event_type="ACK", card_id=CARD_ID, time=T1):
    return AckEvent.from_message(ack(entities, event_type, card_id), time=time)


def sar_ack_hit(tso, eic, **fields):
    source = {"report_type": "sar_ack", "tso": tso, "tso_eic": eic, "sar_message_id": MESSAGE_ID,
              "sar_sent_at": SENT_AT.isoformat(), "acknowledged": False, "acknowledged_at": None}
    source.update(fields)
    return {"_index": "csa-reports-202611", "_id": f"1D_00_20261125T1330_v1_SAR_ACK_{tso}", "_source": source}


def sar_updater(hits=None):
    client = mock.Mock()
    client.search.return_value = {"hits": {"hits": hits if hits is not None else [
        sar_ack_hit("AST", LV), sar_ack_hit("LITGRID", LT), sar_ack_hit("ELERING", EE)]}}
    return SarAckUpdater(client, "csa-reports"), client


def card_hit(acks=None, seq_no=7, card_id=CARD_ID):
    source = {"type": "ADD", "cardId": card_id, "card": {"id": card_id, "entityRecipients": RECIPIENTS}}
    if acks is not None:
        source["acks"] = acks
    return {"_index": CARD_INDEX, "_id": card_id, "_seq_no": seq_no, "_primary_term": 1, "_source": source}


def card_updater(*hit_lists):
    client = mock.Mock()
    client.search.side_effect = [{"hits": {"hits": hits}} for hits in hit_lists]
    return CardAckUpdater(client, "dev-opcoord-cards"), client


def conflict():
    return ConflictError("version_conflict_engine_exception", meta=mock.Mock(status=409), body={})


class TestSarAckUpdater(unittest.TestCase):

    def test_message_id_from_card_id(self):
        self.assertEqual(SarAckUpdater.sar_message_id(CARD_ID), MESSAGE_ID)
        self.assertIsNone(SarAckUpdater.sar_message_id(f"ra_coordination.1D_00_3_{MESSAGE_ID}"))
        self.assertIsNone(SarAckUpdater.sar_message_id(None))

    def test_ack_updates_only_that_tso(self):
        updater, client = sar_updater()
        self.assertEqual(updater.handle(event([LT])), 1)

        query = client.search.call_args.kwargs
        self.assertEqual(query["index"], "csa-reports*")
        self.assertIn({"match_phrase": {"sar_message_id": MESSAGE_ID}}, query["query"]["bool"]["filter"])

        update = client.update.call_args.kwargs
        self.assertEqual((update["index"], update["id"]), ("csa-reports-202611", "1D_00_20261125T1330_v1_SAR_ACK_LITGRID"))
        self.assertEqual(update["doc"], {"sar_card_id": CARD_ID, "last_ack_event": "ACK",
                                         "last_ack_event_at": T1.isoformat(), "acknowledged": True,
                                         "acknowledged_at": T1.isoformat(), "ack_delay_min": 12.5})

    def test_ack_of_several_tsos_and_the_rcc(self):
        updater, client = sar_updater()
        self.assertEqual(updater.handle(event([LT, EE, RCC])), 2)
        self.assertEqual(sorted(call.kwargs["id"][-7:] for call in client.update.call_args_list), ["ELERING", "LITGRID"])

    def test_second_ack_keeps_first_acknowledgement_time(self):
        updater, client = sar_updater([sar_ack_hit("LITGRID", LT, acknowledged=True,
                                                   acknowledged_at=T1.isoformat(), ack_delay_min=12.5)])
        updater.handle(event([LT], time=T2))
        doc = client.update.call_args.kwargs["doc"]
        self.assertNotIn("acknowledged_at", doc)
        self.assertNotIn("ack_delay_min", doc)
        self.assertEqual(doc["last_ack_event_at"], T2.isoformat())

    def test_unack(self):
        updater, client = sar_updater([sar_ack_hit("AST", LV, acknowledged=True, acknowledged_at=T1.isoformat())])
        self.assertEqual(updater.handle(event([LV], event_type="UNACK")), 1)
        doc = client.update.call_args.kwargs["doc"]
        self.assertEqual((doc["acknowledged"], doc["acknowledged_at"], doc["ack_delay_min"], doc["last_ack_event"]),
                         (False, None, None, "UNACK"))

    def test_missing_documents_are_not_created(self):
        updater, client = sar_updater(hits=[])
        self.assertEqual(updater.handle(event([LT])), 0)
        client.update.assert_not_called()

    def test_other_process_is_ignored(self):
        updater, client = sar_updater()
        self.assertEqual(updater.handle(event([LT], card_id="ra_coordination.x_1")), 0)
        client.search.assert_not_called()


class TestCardAckUpdater(unittest.TestCase):

    def test_first_ack_moves_entity_from_pending(self):
        updater, client = card_updater([card_hit()])
        self.assertEqual(updater.handle(event([LT])), 1)

        search = client.search.call_args.kwargs
        self.assertEqual((search["index"], search["query"]), ("dev-opcoord-cards-*", {"ids": {"values": [CARD_ID]}}))
        update = client.update.call_args.kwargs
        self.assertEqual((update["index"], update["id"], update["if_seq_no"], update["if_primary_term"]),
                         (CARD_INDEX, CARD_ID, 7, 1))
        self.assertEqual(update["doc"], {"acks": {
            "entities": [LT], "pending": [RCC, EE, LV], "acknowledged_at": {LT: T1.isoformat()},
            "last_event": "ACK", "last_event_at": T1.isoformat()}})

    def test_next_ack_keeps_first_acknowledgement_time(self):
        acks = {"entities": [LT], "pending": [RCC, EE, LV], "acknowledged_at": {LT: T1.isoformat()}}
        updater, client = card_updater([card_hit(acks)])
        updater.handle(event([LT, LV], time=T2))
        doc = client.update.call_args.kwargs["doc"]["acks"]
        self.assertEqual((doc["entities"], doc["pending"]), ([LT, LV], [RCC, EE]))
        self.assertEqual(doc["acknowledged_at"], {LT: T1.isoformat(), LV: T2.isoformat()})

    def test_unack_returns_entity_to_pending(self):
        acks = {"entities": [LT], "pending": [RCC, EE, LV], "acknowledged_at": {LT: T1.isoformat()}}
        updater, client = card_updater([card_hit(acks)])
        updater.handle(event([LT], event_type="UNACK", time=T2))
        doc = client.update.call_args.kwargs["doc"]["acks"]
        self.assertEqual((doc["entities"], doc["pending"], doc["acknowledged_at"], doc["last_event"]),
                         ([], [RCC, EE, LV, LT], {LT: None}, "UNACK"))

    def test_any_process(self):
        ras_id = "ra_coordination.1D_00_1_x"
        updater, _ = card_updater([card_hit(card_id=ras_id)])
        self.assertEqual(updater.handle(event([EE], card_id=ras_id)), 1)

    def test_card_not_found(self):
        updater, client = card_updater([])
        self.assertEqual(updater.handle(event([LT])), 0)
        client.update.assert_not_called()

    def test_conflict_reads_again_and_retries(self):
        newer = card_hit({"entities": [EE], "pending": [RCC, LT, LV], "acknowledged_at": {EE: T1.isoformat()}}, seq_no=8)
        updater, client = card_updater([card_hit()], [newer])
        client.update.side_effect = [conflict(), None]
        self.assertEqual(updater.handle(event([LT], time=T2)), 1)
        update = client.update.call_args.kwargs
        self.assertEqual((update["if_seq_no"], update["doc"]["acks"]["entities"]), (8, [EE, LT]))

    def test_conflict_gives_up_after_max_attempts(self):
        updater, client = card_updater([card_hit()], [card_hit()], [card_hit()])
        client.update.side_effect = conflict()
        with self.assertRaises(ConflictError):
            updater.handle(event([LT]))
        self.assertEqual(client.update.call_count, 3)


class TestRetrieverRouting(unittest.TestCase):

    def setUp(self):
        self.elastic = mock.Mock()
        self.card_updater = mock.Mock()
        self.sar_updater = mock.Mock()
        self.handler = retriever_handlers.RootRetrievingHandler(elastic_service=self.elastic,
                                                                card_ack_updater=self.card_updater,
                                                                sar_ack_updater=self.sar_updater)

    def send(self, message):
        self.handler.handle(json.dumps(message).encode(), properties=None)

    def test_ack_event_does_not_overwrite_card_document(self):
        for event_type in ("ACK", "UNACK"):
            self.send(ack([LT], event_type=event_type))
        self.assertEqual((self.card_updater.handle.call_count, self.sar_updater.handle.call_count), (2, 2))
        self.elastic.send_to_elastic.assert_not_called()

    def test_ack_event_stored_in_both_places_with_one_time(self):
        self.send(ack([LT, LT]))
        card_event, sar_event = self.card_updater.handle.call_args.args[0], self.sar_updater.handle.call_args.args[0]
        self.assertIs(card_event, sar_event)
        self.assertEqual((card_event.card_id, card_event.entities), (CARD_ID, (LT,)))

    def test_one_failing_store_does_not_stop_the_other(self):
        # The card document is updated first; its failure must not skip the CSA reports update
        self.card_updater.handle.side_effect = RuntimeError("cards index unavailable")
        with self.assertRaises(RuntimeError):
            self.send(ack([LT]))
        self.sar_updater.handle.assert_called_once()

    def test_ack_without_entities_is_not_stored(self):
        message = ack([])
        del message["entitiesAcks"]  # OpFab leaves out empty fields
        self.send(message)
        self.card_updater.handle.assert_not_called()
        self.sar_updater.handle.assert_not_called()

    def test_card_event_is_stored_by_card_id(self):
        self.send({"type": "ADD", "cardId": CARD_ID, "card": {"process": "crosa"}})
        self.assertEqual(self.elastic.send_to_elastic.call_args.kwargs["id"], CARD_ID)
        self.card_updater.handle.assert_not_called()
        self.sar_updater.handle.assert_not_called()

    def test_is_ack_event(self):
        self.assertTrue(is_ack_event({"type": "UNACK"}))
        self.assertFalse(is_ack_event({"type": "UPDATE"}))
        self.assertFalse(is_ack_event([]))


if __name__ == "__main__":
    unittest.main()
