import json
from integrations import elastic
from loguru import logger
from card_retriever.acks import ACK_EVENTS, CardAcks
import settings


conf = settings.get_settings()


class RootRetrievingHandler:

    def __init__(self, debug: bool = conf.retriever.debug):

        self.debug = debug

        # Services initialization
        try:
            self.elastic = elastic.Elastic()
            self.acks = CardAcks(self.elastic.client, conf.retriever.cards_index, conf.retriever.ack_processes)
        except Exception as e:
            logger.error(f"Failed to initialize Elasticsearch service: {e}")

    def handle(self, message: bytes, properties: object, **kwargs):
        """
        Process forward all cards to Elasticsearch, with their acknowledgement status ('acks').
        Acknowledgement events (ACK/UNACK) only update the status of their card, see card_retriever/acks.py.
        """
        # Convert light card to json
        card_json = json.loads(message)

        # if card_json.get("type") in ACK_EVENTS:
        #     updated = self.acks.on_ack(card_json)
        #     logger.info(f"{card_json['type']} of card {card_json.get('cardId')} by {card_json.get('entitiesAcks')}, "
        #                 f"card documents updated: {updated}")
        #     return message, properties

        # Publish to Elasticsearch
        _id = card_json.get("cardId")
        if card_json.get("type") in ACK_EVENTS:
            _id = f"{_id}_{card_json.get('entitiesAcks')}"
        response = self.elastic.send_to_elastic(index=conf.retriever.cards_index,
                                                json_message=card_json,
                                                # json_message=self.acks.on_card(card_json),
                                                id=_id)

        logger.success(f"Message handling completed successfully")

        return message, properties
