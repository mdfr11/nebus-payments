from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str
    rabbitmq_url: str
    api_key: SecretStr = Field(min_length=1)


settings = Settings()
