from nba_rotation_patterns.jobs.create_subs_up_to_date import create_subs_up_to_date
from nba_rotation_patterns.generic.print_to_log.main import print_to_log
import time
from nba_rotation_patterns.generic.save_last_modified import load_date, store_date
from datetime import date

import warnings
warnings.filterwarnings('ignore', category=UserWarning, module='sqlalchemy')

season_id = '2026-27'
season_type = ['Pre Season', 'Regular Season', 'Playoffs']
games_buffer = 20


def scheduled_job():
    print_to_log('Beginning daily scheduled job.')
    result = False
    last_modified = load_date()
    print_to_log('Last ran on {}'.format(last_modified))

    if last_modified == date.today():
        return

    try:
        while not result:
            result, end_date = create_subs_up_to_date(date=last_modified,
                                      season_id=season_id, season_type=season_type[1],
                                      number_of_games=games_buffer)
            if not result:
                time.sleep(5)
    except Exception as e:
        raise
    print_to_log('Processed games up until {}'.format(end_date))
    store_date(end_date)

