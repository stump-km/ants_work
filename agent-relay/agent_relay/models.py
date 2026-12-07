from __future__ import annotations

import json
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field, field_validator

Identifier = Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")]


class SubjectCreate(BaseModel):
    subject_id: Identifier
    kind: Literal["human", "agent", "service"]
    display_name: str = Field(min_length=1, max_length=120)
    group_id: Identifier = "default"
    adapter: str | None = Field(default=None, min_length=1, max_length=64)
    capabilities: list[Identifier] = Field(default_factory=list, max_length=50)


class SessionOpen(BaseModel):
    subject_id: Identifier
    confirmation: str = Field(min_length=1, max_length=512)
    agent_id: Identifier | None = None
    agent_confirmation: str | None = Field(default=None, max_length=512)
    group_id: Identifier = "default"


class SessionRoleChange(BaseModel):
    role: Literal["participant"]


class SubjectChange(BaseModel):
    subject_id: Identifier
    confirmation: str = Field(min_length=1, max_length=512)
    agent_confirmation: str | None = Field(default=None, max_length=512)


class OrchestratorTransfer(BaseModel):
    to_session_id: Identifier


class MessageSend(BaseModel):
    recipient_agent: Identifier
    topic: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")
    payload: dict[str, Any] = Field(default_factory=dict)
    reply_to: str | None = Field(default=None, max_length=128)
    idempotency_key: str | None = Field(default=None, max_length=128)

    @field_validator("payload")
    @classmethod
    def valid_payload(cls, value: dict[str, Any]) -> dict[str, Any]:
        encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        if len(encoded.encode("utf-8")) > 262_144:
            raise ValueError("payload exceeds 256 KiB")
        return value


class MessageAck(BaseModel):
    message_id: str = Field(min_length=1, max_length=128)


class TaskCreate(MessageSend):
    timeout_seconds: int = Field(default=300, ge=5, le=86400)
    max_attempts: int = Field(default=1, ge=1, le=10)


class TaskHeartbeat(BaseModel):
    lease_id: str = Field(min_length=1, max_length=128)


class TaskComplete(BaseModel):
    lease_id: str = Field(min_length=1, max_length=128)
    result: dict[str, Any] = Field(default_factory=dict)

    @field_validator("result")
    @classmethod
    def valid_result(cls, value: dict[str, Any]) -> dict[str, Any]:
        encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        if len(encoded.encode("utf-8")) > 262_144:
            raise ValueError("result exceeds 256 KiB")
        return value


class TaskFail(BaseModel):
    lease_id: str = Field(min_length=1, max_length=128)
    error: str = Field(min_length=1, max_length=2000)
    retry: bool | None = None


class AgentHeartbeat(BaseModel):
    adapter: str | None = Field(default=None, min_length=1, max_length=64)
    capabilities: list[Identifier] | None = Field(default=None, max_length=50)


class MessageBatchSend(BaseModel):
    messages: list[MessageSend] = Field(min_length=1, max_length=1000)
    compact: bool = False


class MessageBatchAck(BaseModel):
    message_ids: list[str] = Field(min_length=1, max_length=1000)
