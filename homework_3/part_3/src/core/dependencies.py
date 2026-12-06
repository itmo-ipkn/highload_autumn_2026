from fastapi import Depends
from redis.asyncio import Redis

from core.redis import get_redis
from repositories.leader_board_redis import RedisLeaderBoardRepository
from services.leader_board_service import LeaderBoardService


def get_leader_board_repo(
    redis_client: Redis = Depends(get_redis),
) -> RedisLeaderBoardRepository:
    return RedisLeaderBoardRepository(redis_client)


def get_leader_board_service(
    board_repo: RedisLeaderBoardRepository = Depends(get_leader_board_repo),
):
    return LeaderBoardService(repo=board_repo)
