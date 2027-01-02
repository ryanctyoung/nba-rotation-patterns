import pickle
import os
import sys
from pathlib import Path

from datetime import date, timedelta

root_dir =  Path.cwd()

def store_date(end_date):
    if end_date is None or end_date == '':
        return
    db = {'last_modified': end_date}

    # It's important to use binary mode
    dbFile = open(f'{root_dir}\\pickle\\date_last_completed', 'wb')

    # source, destination
    pickle.dump(db, dbFile)
    dbFile.close()


def load_date():
    # for reading also binary mode is important
    dbfile = open(f'{str(root_dir)}/src/nba_rotation_patterns/pickle/date_last_completed', 'rb')
    db = pickle.load(dbfile)
    last_modified = db['last_modified']
    dbfile.close()
    return last_modified

if __name__ == '__main__':
    print(str(root_dir))