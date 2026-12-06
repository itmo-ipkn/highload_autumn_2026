from fastapi import APIRouter, Depends

from core.dependencies import get_leader_board_service
from core.logger import get_logger
from db.schemas import LeaderBoard, UserScore
from services.leader_board_service import LeaderBoardService

logger = get_logger(__name__)
router = APIRouter(prefix="/api/v1", tags=["leader_board"])


@router.post("/leader_board", name="user_score_create")
async def create_item(
    user_score: UserScore,
    leader_board: LeaderBoardService = Depends(get_leader_board_service),
) -> UserScore:
    return await leader_board.add(user_score)


@router.get("/leader_board", name="get_leader_board")
async def get_leader_board(
    leader_board: LeaderBoardService = Depends(get_leader_board_service),
) -> LeaderBoard:
    return await leader_board.get_leader_board()
