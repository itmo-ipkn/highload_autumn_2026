from db.schemas import LeaderBoard, UserScore
from repositories.leader_board_redis import RedisLeaderBoardRepository


class LeaderBoardService:
    def __init__(self, repo: RedisLeaderBoardRepository):
        self.repo = repo
        self.board_key = "leader_board"
        self.leaders_count = 10

    async def add(self, score: UserScore) -> UserScore:
        return await self.repo.add_score(self.board_key, score)

    async def get_leader_board(self) -> LeaderBoard:
        return await self.repo.get_leader_board(
            self.board_key, self.leaders_count
        )
