from redis.asyncio import Redis

from db.schemas import LeaderBoard, UserScore


class RedisLeaderBoardRepository:
    def __init__(self, redis_client: Redis) -> None:
        self.db = redis_client

    async def add_score(
        self, leader_board: str, score: UserScore
    ) -> UserScore:
        new_score = await self.db.zadd(
            leader_board, {f"{score.username}": score.value}, incr=True
        )
        return UserScore(username=score.username, value=new_score)

    async def get_leader_board(
        self, leader_board: str, leaders_count: int
    ) -> LeaderBoard:
        raw_scores = await self.db.zrange(
            leader_board,
            0,
            leaders_count - 1,
            desc=True,
            use_rev=True,
            withscores=True,
        )
        leader_board = [
            UserScore(username=name, value=value)
            for (name, value) in raw_scores
        ]
        return LeaderBoard(leaders=leader_board)
