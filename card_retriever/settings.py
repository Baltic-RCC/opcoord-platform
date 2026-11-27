from functools import lru_cache
from dataclasses import dataclass
import uuid
from pathlib import Path
from pydantic import BaseModel, Field
from pydantic_settings import SettingsConfigDict, BaseSettings
from config.integrations import ElasticSettings, RabbitMqSettings


class WorkerSettings(BaseSettings):
    worker_name: str = "card-retriever"
    worker_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    rmq_queue_in: str = "opcoord.cards.retrieve.elastic-storage"


class BusinessSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=Path(__file__).parent.parent.joinpath("config/.env"),
                                      env_prefix="RETRIEVER_",
                                      extra="ignore")

    cards_index: str = "opcoord-cards"
    debug: bool = False

    # OpFab ACK/UNACK events of SAR cards update the 'sar_ack' documents CSA writes to this index
    reports_index: str = "csa-reports"


@dataclass(frozen=True)
class RetrieverConfig:
    elastic: ElasticSettings
    rmq: RabbitMqSettings
    retriever: BusinessSettings


@lru_cache(maxsize=1)
def get_settings() -> RetrieverConfig:
    return RetrieverConfig(
        elastic=ElasticSettings(),
        rmq=RabbitMqSettings(),
        retriever=BusinessSettings(),
    )


if __name__ == "__main__":
    print(get_settings())
