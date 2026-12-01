import json
import time
from datetime import datetime, timedelta
import pytz
from integrations import elastic
from loguru import logger
import settings


conf = settings.get_settings()


def ack_status(card: dict, acknowledged) -> dict:
    """
    Acknowledgement status of a card: every TSO recipient of the card is either acknowledged or not.
    The card publisher (Baltic RCC) is not a TSO, so it is in neither list.
    """
    tsos = [entity for entity in card.get("entityRecipients") or [] if entity != card.get("publisher")]
    return {"acknowledged": [tso for tso in tsos if tso in acknowledged],
            "not_acknowledged": [tso for tso in tsos if tso not in acknowledged]}


class RootRetrievingHandler:

    def __init__(self, debug: bool = conf.retriever.debug):

        self.debug = debug

        # Services initialization
        try:
            self.elastic = elastic.Elastic()
        except Exception as e:
            logger.error(f"Failed to initialize Elasticsearch service: {e}")

    def handle(self, message: bytes, properties: object, **kwargs):
        """
        Process forward all cards to Elasticsearch, with their acknowledgement status ('acks').
        Acknowledgement messages (ACK/UNACK) only update the 'acks' of their card.
        """
        # Convert light card to json
        card_json = json.loads(message)

        if card_json.get("type") in ("ACK", "UNACK"):
            self.handle_ack(card_json)
            return message, properties

        # New or updated card: acknowledgements that came with the card, all other TSOs not acknowledged
        card = card_json.get("card")
        if isinstance(card, dict):
            card_json["acks"] = ack_status(card, card.get("entitiesAcks") or [])

        # Publish to Elasticsearch
        response = self.elastic.send_to_elastic(index=conf.retriever.cards_index,
                                                json_message=card_json,
                                                id=card_json.get("cardId"))

        logger.success(f"Message handling completed successfully")

        return message, properties

    def handle_ack(self, message: dict):
        """
        A TSO pressed acknowledge (ACK) or cancelled it (UNACK) on a card. OpFab sends only the entities of that
        one click, so they are added to or removed from the entities that already acknowledged the card.
        """
        entities = set(message.get("entitiesAcks") or [])
        documents = self.elastic.get_docs_by_query(index=f"{conf.retriever.cards_index}-*",
                                                   query={"ids": {"values": [message.get("cardId")]}},
                                                   return_df=False)
        for document in documents:
            card = document["_source"].get("card") or {}
            # A card stored without 'acks' starts from the acknowledgements that came with the card
            before = (document["_source"].get("acks") or {}).get("acknowledged", card.get("entitiesAcks") or [])
            if message["type"] == "ACK":
                acknowledged = set(before) | entities
            else:
                acknowledged = set(before) - entities
            self.elastic.client.update(index=document["_index"], id=document["_id"],
                                       doc={"acks": ack_status(card, acknowledged)}, retry_on_conflict=3)

        logger.info(f"{message['type']} of card {message.get('cardId')} by {sorted(entities)}, "
                    f"card documents updated: {len(documents)}")

    # Fake auto-ack, optional (RETRIEVER_AUTO_ACK=true).
    # To remove it: delete the two methods below, the 'auto_ack' setting and its lines in worker.py.

    def auto_ack_loop(self, every_minutes: int = 60):
        """
        Runs auto_ack_yesterday every hour. The worker starts it in a background thread, so a failure here
        never stops the storing of cards and acks.
        """
        try:
            from integrations import opfab  # needs the OPFAB_ settings, so it is imported only when the auto-ack is on
            opfab_session = opfab.AuthenticatedSession()
        except Exception as e:
            logger.error(f"Auto-ack not started: {e}")
            return
        while True:
            try:
                self.auto_ack_yesterday(opfab_session)
            except Exception as e:
                logger.error(f"Auto-ack failed: {e}")
            time.sleep(every_minutes * 60)

    def auto_ack_yesterday(self, opfab_session, now: datetime | None = None):
        """
        Acknowledges in OpFab yesterday's cards (card.startDate, Vilnius time) for the TSOs that did not.
        OpFab then sends the usual ACK messages, which update 'acks'. The TSOs are also kept in
        'acks.auto_acknowledged', so these fake acks can be told apart from real ones.
        """
        vilnius = pytz.timezone("Europe/Vilnius")
        today = (now or datetime.now(pytz.utc)).astimezone(vilnius).date()
        start, end = (int(vilnius.localize(datetime.combine(day, datetime.min.time())).timestamp() * 1000)
                      for day in (today - timedelta(days=1), today))
        query = {"bool": {"filter": [{"range": {"card.startDate": {"gte": start, "lt": end}}},
                                     {"exists": {"field": "acks.not_acknowledged"}}],
                          "must_not": [{"exists": {"field": "acks.auto_acknowledged"}}]}}
        documents = self.elastic.get_docs_by_query(index=f"{conf.retriever.cards_index}-*", query=query,
                                                   size=1000, return_df=False)
        for document in documents:
            tsos = document["_source"]["acks"]["not_acknowledged"]
            try:
                card_uid = document["_source"]["card"]["uid"]
                opfab_session.request("POST", f"{opfab_session.base_url}/cardspub/cards/userAcknowledgement/{card_uid}",
                                      json=tsos)
            except Exception as e:
                logger.warning(f"Auto-ack of card {document['_id']} failed: {e}")
                continue
            self.elastic.client.update(index=document["_index"], id=document["_id"],
                                       doc={"acks": {"auto_acknowledged": tsos}}, retry_on_conflict=3)
            logger.info(f"Auto-acknowledged card {document['_id']} for {tsos}")
