
import sqlalchemy as sa


from nba_api.stats.endpoints import leaguegamelog
from nba_rotation_patterns.database.connect import get_sql_session


team_id = 1610612744
season_id = '2025-26'
game_id = '0022500002'
season_type = 'Regular Season'
timeout = 30
retry_attempts = 7
date = ['12/28/2026']

if __name__== '__main__':

  session = get_sql_session()
  with session.begin() as conn:
    metadata = sa.MetaData()

    game_log = leaguegamelog.LeagueGameLog(
      timeout=timeout,
      season=season_id,
      player_or_team_abbreviation='T',
      season_type_all_star=season_type,
      date_from_nullable=[date]
    ).get_data_frames()[0]


    game_log.to_sql(
        name="games",
        con=conn,
        if_exists="replace",
        schema="rotations"
    )