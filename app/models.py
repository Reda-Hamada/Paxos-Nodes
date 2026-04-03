from typing import Optional

from pydantic import BaseModel, Field


class PrepareRequest(BaseModel):
    proposal_number: int = Field(..., gt=0, description="Unique proposal number")


class PrepareResponse(BaseModel):
    status: str
    promised_number: int = -1
    accepted_number: int = -1
    accepted_value: Optional[str] = None


class AcceptRequest(BaseModel):
    proposal_number: int = Field(..., gt=0)
    value: str = Field(..., min_length=1)


class AcceptResponse(BaseModel):
    status: str
    accepted_number: int = -1
    accepted_value: Optional[str] = None


class LearnRequest(BaseModel):
    chosen_value: str = Field(..., min_length=1)


class LearnResponse(BaseModel):
    status: str
    chosen_value: Optional[str] = None
