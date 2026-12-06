from pydantic import BaseModel


class UserScore(BaseModel):
    username: str
    value: int


class LeaderBoard(BaseModel):
    leaders: list[UserScore]
