import json
from integrations import elastic
from loguru import logger
from card_retriever.acks import AckEvent, CardAckUpdater, SarAckUpdater, is_ack_event
import settings


conf = settings.get_settings()


class RootRetrievingHandler:

    def __init__(self,
                 debug: bool = conf.retriever.debug,
                 elastic_service: elastic.Elastic | None = None,
                 card_ack_updater: CardAckUpdater | None = None,
                 sar_ack_updater: SarAckUpdater | None = None):

        self.debug = debug
        self.card_ack_updater = card_ack_updater
        self.sar_ack_updater = sar_ack_updater

        # Services initialization
        try:
            self.elastic = elastic_service or elastic.Elastic()
            self.card_ack_updater = card_ack_updater or CardAckUpdater(self.elastic.client, conf.retriever.cards_index)
            self.sar_ack_updater = sar_ack_updater or SarAckUpdater(self.elastic.client, conf.retriever.reports_index)
        except Exception as e:
            logger.error(f"Failed to initialize Elasticsearch service: {e}")

    def handle(self, message: bytes, properties: object, **kwargs):
        """
        Card events (ADD/UPDATE/DELETE, 'card' exchange) are stored as one document per card.
        Acknowledgement events (ACK/UNACK, 'ack' exchange) have no card, so they never replace the card
        document: see handle_ack.
        """
        card_json = json.loads(message)

        if is_ack_event(card_json):
            self.handle_ack(card_json)
            return message, properties

        # Publish to Elasticsearch
        response = self.elastic.send_to_elastic(index=conf.retriever.cards_index,
                                                json_message=card_json,
                                                id=card_json.get("cardId"))

        logger.success(f"Message handling completed successfully")

        return message, properties

    def handle_ack(self, message: dict):
        """
        Stores one ACK/UNACK event, with one time, on the card document (any process) and, for SAR cards,
        on the TSO documents in the CSA reports index. Both are tried even if one fails; then the failure is raised.
        """
        event = AckEvent.from_message(message)
        if not event.card_id or not event.entities:
            logger.warning(f"{event.type} without card id or entities, not stored: {message}")
            return

        updated, failed = {}, []
        for name, updater in (("card", self.card_ack_updater), ("SAR TSO", self.sar_ack_updater)):
            try:
                updated[name] = updater.handle(event)
            except Exception as error:
                logger.exception(f"{event.type} of card {event.card_id} not stored on {name} documents: {error}")
                failed.append(name)

        logger.info(f"{event.type} of card {event.card_id} by {list(event.entities)}, documents updated: {updated}")
        if failed:
            raise RuntimeError(f"{event.type} of card {event.card_id} not stored on {', '.join(failed)} documents")
